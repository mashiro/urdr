//go:build denseprofile

package main

import (
	"bytes"
	"context"
	"encoding/binary"

	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

// pairHandler exists only on the private test listener. Each name is
// explicitly attached to this Gateway's immutable source.
func (p *profileGateway) pairHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", handler(p))
	mux.HandleFunc("POST /pair", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		name := r.Header.Get("Subscriber")
		s := p.names[name]
		if s == nil {
			http.Error(w, "unknown", 403)
			return
		}
		width := 2
		if r.Header.Get("Width") == "1" {
			width = 1
		}
		out, e := p.pullPair(r.Context(), name, width)
		data := frame(out)
		end := time.Now()
		p.mu.Lock()
		defer p.mu.Unlock()
		s.Calls++
		if e != nil {
			if r.Context().Err() == nil {
				s.Failures++
			}
			http.Error(w, "unresolved", 503)
			return
		}
		s.Pulls++
		s.Bytes += len(data)
		s.pull = append(s.pull, end.Sub(start).Microseconds())
		switch len(out) {
		case 0:
			s.Empty++
		case 2:
			s.Pairs++
		}
		for _, entry := range out {
			s.Delivered += len(entry.GetRecords())
			s.pending[entry.GetGrantId()] = entry.GetRecords()
			if p.events != nil {
				for _, rec := range entry.GetRecords() {
					p.events.add(rec.GetStreamId(), "pull", name, rec.GetPosition(), rec.GetRecordedMicros(), start.UnixNano(), end.UnixNano())
				}
			}
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(data)
	})
	return mux
}

type pairClient struct {
	tracedSubscriber
	url      string
	width    int
	now      func() time.Time
	pressure sync.Map
}

func newPairClient(ctx context.Context, url string, width int, log *pollLog) *pairClient {
	return &pairClient{tracedSubscriber: tracedSubscriber{ctx, 0, log}, url: url, width: width, now: time.Now}
}

type timedEntry struct {
	response *v.PullResponse
	expires  time.Time
}

func decodePair(data []byte, width int) ([]timedEntry, error) {
	var out []timedEntry
	for len(data) > 0 {
		if len(out) >= width || len(data) < 12 {
			return nil, gap()
		}
		expires := time.Unix(0, int64(binary.BigEndian.Uint64(data)))
		data = data[8:]
		n := int(binary.BigEndian.Uint32(data))
		data = data[4:]
		entry := new(v.PullResponse)
		if n > len(data) || proto.Unmarshal(data[:n], entry) != nil || entry.GetGrantId() == "" || len(entry.GetRecords()) == 0 {
			return nil, gap()
		}
		out = append(out, timedEntry{entry, expires})
		data = data[n:]
	}
	return out, nil
}

func (c *pairClient) PullPair(name string, apply func(context.Context, *v.PullResponse) error) error {
	start := time.Now()
	req, e := http.NewRequestWithContext(c, http.MethodPost, c.url+"/pair", bytes.NewReader(nil))
	if e != nil {
		return e
	}
	width := c.width
	if _, slow := c.pressure.LoadAndDelete(name); slow {
		width = 1
	}
	req.Header.Set("Subscriber", name)
	if width == 1 {
		req.Header.Set("Width", "1")
	}
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	data, e := io.ReadAll(io.LimitReader(res.Body, singleWire+1))
	if e != nil || len(data) > singleWire || res.StatusCode != 200 {
		return errors.New("pair unavailable")
	}
	out, e := decodePair(data, width)
	if e != nil {
		return e
	}
	returned := time.Now()
	if len(out) == 0 {
		expired := false
		select {
		case <-c.Done():
		case <-time.After(30 * time.Millisecond):
			expired = true
		}
		c.Poll(name, "", start.UnixNano(), returned.UnixNano(), returned.Add(30*time.Millisecond).UnixNano(), time.Now().UnixNano(), expired)
		return nil
	}
	c.Poll(name, out[0].response.GetRecords()[0].GetPosition(), start.UnixNano(), returned.UnixNano(), 0, 0, false)
	var failure error
	for _, entry := range out {
		if c.Err() != nil {
			return c.Err()
		}
		slack := entry.expires.Add(-skew).Sub(c.now())
		if slack <= 0 {
			return context.DeadlineExceeded
		}
		ctx, cancel := context.WithTimeout(c, slack)
		began := time.Now()
		err := apply(ctx, entry.response)
		if err != nil && ctx.Err() == nil {
			// Check progress before treating an ambiguous response as a miss.
			records := entry.response.GetRecords()
			token := records[len(records)-1].GetPosition()
			progress, e := wire(c.url).Passed(ctx, v.PassedRequest_builder{Subscriber: name, Token: token}.Build())
			if e == nil && progress.GetPassed() {
				err = nil
			}
		}
		cancel()
		if err != nil || time.Since(began) > pairTime {
			c.pressure.Store(name, true)
		}
		failure = errors.Join(failure, err)
	}
	return failure
}
