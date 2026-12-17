package main

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"sync"
	"time"
)

// phaseTotals accumulates complete operations by completion interval.
type phaseTotals struct {
	mu                 sync.Mutex
	calls, total, peak int64
}

func (p *phaseTotals) record(d time.Duration) {
	us := d.Microseconds()
	p.mu.Lock()
	p.calls++
	p.total += us
	p.peak = max(p.peak, us)
	p.mu.Unlock()
}

func (p *phaseTotals) take() [3]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := [3]int64{p.calls, p.total, p.peak}
	p.calls, p.total, p.peak = 0, 0, 0
	return r
}

type deliveryPhases struct{ wait, pull, sql, ack phaseTotals }

var deliverySample deliveryPhases

func (p *deliveryPhases) rpc(req *http.Request, d time.Duration) {
	switch path.Base(req.URL.Path) {
	case "Pull":
		p.pull.record(d)
	case "Ack":
		p.ack.record(d)
	}
}

func (p *deliveryPhases) report(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			fmt.Println("DELIVERY", now.UnixMilli(), p.wait.take(), p.pull.take(), p.sql.take(), p.ack.take())
		}
	}
}

type phaseTransport struct{ next http.RoundTripper }

func (p phaseTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
	res, e := p.next.RoundTrip(r)
	deliverySample.rpc(r, time.Since(start))
	return res, e
}
