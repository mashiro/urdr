package main

import (
	"cmp"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"slices"
	"sync/atomic"
	"time"
)

const sampleEvery = 32

// writeSample measures one POST through receipt of response headers.
// Read includes transaction setup. Commit includes waiting for the stamp.
type writeSample struct {
	Total, Dispatch, Acquire, Serve, Read, Stage, Commit, Attempts, Version int64
}

func (p *writeSample) post(client *http.Client, url string, due time.Time) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Trial-Timing", "1")
	var acquired atomic.Int64
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { acquired.Store(time.Since(due).Microseconds()) }}
	p.Dispatch = time.Since(due).Microseconds()
	res, err := client.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	p.Total = time.Since(due).Microseconds()
	p.Acquire = acquired.Load()
	if err == nil {
		p.parse(res.Header.Get("X-Trial-Timing"))
	}
	return res, err
}

func (p *writeSample) parse(raw string) {
	if _, err := fmt.Sscan(raw, &p.Serve, &p.Read, &p.Stage, &p.Commit, &p.Attempts, &p.Version); err != nil {
		p.Attempts = 0
	}
}

func (p writeSample) valid() bool {
	return p.Attempts > 0 && p.Dispatch >= 0 && p.Acquire >= p.Dispatch && p.Total >= p.Acquire+p.Serve && p.Version >= 0 && p.Read >= p.Version &&
		p.Stage >= 0 && p.Commit >= 0 && p.Serve >= p.Read+p.Stage+p.Commit
}

// reportWrites groups the same requests by scheduled time and total latency.
// Never subtract percentiles from independent distributions.
func reportWrites(samples []writeSample, rate int) {
	for i := 1; i <= 4; i++ {
		rows := samples[(10*i*rate+sampleEvery-1)/sampleEvery : (10*(i+1)*rate+sampleEvery-1)/sampleEvery]
		if len(rows) == 0 {
			continue
		}
		slices.SortFunc(rows, func(a, b writeSample) int { return cmp.Compare(a.Total, b.Total) })
		for _, group := range [][]writeSample{rows, rows[len(rows)*99/100:]} {
			var sums [9]int64
			invalid := 0
			for _, p := range group {
				if !p.valid() {
					invalid++
					continue
				}
				for k, n := range [...]int64{p.Total, p.Dispatch, p.Acquire - p.Dispatch, p.Serve, p.Read, p.Stage, p.Commit, p.Attempts, p.Version} {
					sums[k] += n
				}
			}
			fmt.Println("WRITES", i, len(group), invalid, sums)
		}
	}
}
