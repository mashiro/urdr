package main

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"
)

// peers rotates Fleet RPCs across gateways sharing one FDB database.
// A transport failure affects future requests only. The caller owns retries.
type peers struct {
	next      atomic.Uint64
	transport http.RoundTripper
	hosts     []string
	cooldowns []atomic.Pointer[cooldown]
	maxDelay  time.Duration
	now       func() time.Time
}

// A nil cooldown denotes a healthy gateway. A gated subscriber reserves
// one request to test recovery. The transport never replays a failed call.
type cooldown struct {
	until time.Time
	delay time.Duration
	ready bool
}

var probing = &cooldown{}

func newPeers(endpoints []string) *peers {
	p := &peers{transport: http.DefaultTransport, cooldowns: make([]atomic.Pointer[cooldown], len(endpoints)), now: time.Now}
	for _, endpoint := range endpoints {
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			panic("expected a private HTTP gateway origin")
		}
		p.hosts = append(p.hosts, u.Host)
	}
	return p
}

// admit reserves the next request as a recovery probe only for clients
// with a bounded transport. Other clients retain their fixed cooldown.
func (p *peers) admit(i int) (*cooldown, bool) {
	state := &p.cooldowns[i]
	prior := state.Load()
	if prior == nil {
		return nil, true
	}
	if prior == probing || p.now().Before(prior.until) {
		return nil, false
	}
	if p.maxDelay == 0 {
		return nil, true
	}
	if !state.CompareAndSwap(prior, probing) {
		return nil, false
	}
	if !prior.ready {
		go p.check(i, prior.delay)
		return nil, false
	}
	return prior, true
}

// check sends no grant or application data. It runs independently of
// the caller using the healthy peer and cannot occupy the Pull slot.
// A live HTTP server still has to complete a real RPC to reset backoff.
func (p *peers) check(i int, delay time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+p.hosts[i]+"/readyz", nil)
	if err == nil {
		res, err := p.transport.RoundTrip(req)
		if err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusOK {
				p.cooldowns[i].Store(&cooldown{delay: delay, ready: true})
				return
			}
		}
	}
	p.backoff(i, delay)
}

func (p *peers) backoff(i int, previous time.Duration) {
	delay := min(2*previous, p.maxDelay)
	p.cooldowns[i].Store(&cooldown{until: p.now().Add(delay), delay: delay})
}

func (p *peers) finish(i int, prior *cooldown, err, ctxErr error) {
	state := &p.cooldowns[i]
	if p.maxDelay == 0 {
		if err != nil && ctxErr == nil {
			state.Store(&cooldown{until: p.now().Add(time.Second)})
		}
		return
	}
	if prior != nil {
		// This request owns the recovery attempt. Cancellation says
		// nothing about gateway health, so allow another attempt.
		switch {
		case err == nil:
			state.Store(nil)
		case ctxErr != nil:
			state.Store(prior)
		default:
			p.backoff(i, prior.delay)
		}
	} else if err != nil && ctxErr == nil {
		// Concurrent failures from the healthy period count only once.
		state.CompareAndSwap(nil, &cooldown{until: p.now().Add(time.Second), delay: time.Second})
	}
}

func (p *peers) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Context().Err() == nil {
		start := int((p.next.Add(1) - 1) % uint64(len(p.hosts)))
		for offset := range p.hosts {
			i := (start + offset) % len(p.hosts)
			prior, ok := p.admit(i)
			if !ok {
				continue
			}
			req := r.WithContext(r.Context())
			target := *r.URL
			target.Host = p.hosts[i]
			req.URL, req.Host = &target, target.Host
			res, err := p.transport.RoundTrip(req)
			p.finish(i, prior, err, r.Context().Err())
			return res, err
		}
	}
	if r.Body != nil {
		_ = r.Body.Close()
	}
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("no gateway available")
}
