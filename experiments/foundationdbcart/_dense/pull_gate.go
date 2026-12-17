package main

import (
	"net/http"
	"time"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// pullGate keeps one grant request in flight per subscriber client.
// The response headers are sent after the Gateway commits the grant.
// SQL callbacks and acknowledgements do not hold the slot.
type pullGate struct {
	next        http.RoundTripper
	slot        chan struct{}
	observeWait func(time.Duration)
}

func newPullGate(next http.RoundTripper, observeWait func(time.Duration)) http.RoundTripper {
	return &pullGate{next: next, slot: make(chan struct{}, 1), observeWait: observeWait}
}

func (g *pullGate) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == urdrv1connect.ClusterServicePullProcedure {
		var start time.Time
		if g.observeWait != nil {
			start = time.Now()
		}
		select {
		case g.slot <- struct{}{}:
			if g.observeWait != nil {
				g.observeWait(time.Since(start))
			}
			defer func() { <-g.slot }()
		case <-r.Context().Done():
			if r.Body != nil {
				_ = r.Body.Close()
			}
			return nil, r.Context().Err()
		}
	}
	return g.next.RoundTrip(r)
}
