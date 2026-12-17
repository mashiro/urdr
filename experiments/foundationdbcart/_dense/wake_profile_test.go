//go:build denseprofile

package main

import (
	"context"
	"sync"
)

// wakeTrial joins a committed inspection to the matching client response.
// Only the latest grant per name can match. A racing response can lose a
// signal. Nothing drains this slot when a helper finishes.
type wakeTrial struct {
	tracedSubscriber
	mu                    sync.Mutex
	latest                map[string]*spareSample
	active                map[string]bool
	workers               sync.WaitGroup
	started, busy, failed int
	launches              [][2]string
}

func newWake(ctx context.Context, log *pollLog) *wakeTrial {
	return &wakeTrial{tracedSubscriber: tracedSubscriber{ctx, 0, log},
		latest: make(map[string]*spareSample), active: make(map[string]bool)}
}

func (w *wakeTrial) record(s *spareSample) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.latest[s.Name] = s
}

// Wake runs on the primary only, before applying its successful grant.
func (w *wakeTrial) Wake(name, ticket string, pull func(context.Context) error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.latest[name]
	if s == nil || s.ticket != ticket {
		return
	}
	delete(w.latest, name)
	if w.Err() != nil || len(s.Other) < 2 {
		return
	}
	if w.active[name] {
		w.busy++
		return
	}
	w.active[name] = true
	w.started++
	w.launches = append(w.launches, [2]string{name, s.Position})
	w.workers.Go(func() {
		err := pull(tracedSubscriber{w.Context, 1, w.log})
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil && w.Err() == nil {
			w.failed++
		}
		delete(w.active, name)
	})
}

// wait follows the primary's exit, so no new workers can start.
func (w *wakeTrial) wait() { w.workers.Wait() }

func wakeShard(slot, phaseSize int) int {
	switch slot / phaseSize {
	case 1:
		return (slot*17 + 9) % 64
	case 2:
		if slot%128 < 4 {
			return slot % 128
		}
	}
	return 47
}
