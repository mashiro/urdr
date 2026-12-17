package main

import "sync"

const probeWidth = 8

// pullPolicy is local to one Gateway and subscriber. Concurrent polls
// contribute in observation order, even if they started in another mode.
type pullPolicy struct {
	mu     sync.Mutex
	full   bool
	streak int
}

func (g *gateway) policy(name string) *pullPolicy {
	p, _ := g.policies.LoadOrStore(name, new(pullPolicy))
	return p.(*pullPolicy)
}

func (p *pullPolicy) window() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.full
}

func (p *pullPolicy) observe(hit bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if hit != p.full {
		p.streak = 0
		return false
	}
	p.streak++
	if p.streak < 4 {
		return false
	}
	p.streak = 0
	p.full = !p.full
	return true
}
