package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestAdaptiveStreak(t *testing.T) {
	var p pullPolicy
	for i, hit := range []bool{false, false, false, true, false, false, false, false, true, true, true, false, true, true, true, true} {
		p.observe(hit)
		if p.window() != (i < 7 || i >= 15) {
			t.Fatal(i)
		}
	}
	var calls sync.WaitGroup
	for range 32 {
		calls.Go(func() { p.observe(false) })
	}
	calls.Wait()
	if p.window() {
		t.Fatal("lost misses")
	}
}

func TestAdaptiveRetry(t *testing.T) {
	a, b := pair(t, 64)
	a.adaptive, b.adaptive = true, true
	// Start just after A, forcing the discarded attempt to miss the window.
	turn := new(atomic.Uint64)
	turn.Store(uint64(a.shard("A")))
	a.turns.Store("one", turn)
	checkSelectedLaneConflict(t, a, b)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := a.Pull(ctx, v.PullRequest_builder{Subscriber: "one"}.Build()); err == nil {
		t.Fatal("expected canceled Pull")
	}
	p := a.policy("one")
	p.observe(false)
	p.observe(false)
	if !p.window() {
		t.Fatal("counted intermediate attempt")
	}
	p.observe(false)
	if p.window() || !a.policy("two").window() || !b.policy("one").window() {
		t.Fatal("empty retry or isolation")
	}
}

func TestAdaptiveConcurrent(t *testing.T) {
	a, b := pair(t, 64)
	a.adaptive, b.adaptive = true, true
	checkConcurrentGrants(t, a, b)
}

func TestAdaptiveGrant(t *testing.T) {
	a, b := pair(t, 64)
	a.adaptive, b.adaptive = true, true
	checkGrant(t, a, b)
}

func TestAdaptiveTurns(t *testing.T) {
	a, _ := pair(t, 64)
	a.adaptive = true
	checkSparseBacklog(t, a)
}

func TestAdaptiveConcurrentEmpty(t *testing.T) {
	a, _ := pair(t, 64)
	a.adaptive = true
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			r, e := a.Pull(t.Context(), v.PullRequest_builder{Subscriber: "idle"}.Build())
			if e != nil || r.GetGrantId() != "" {
				t.Error(r, e)
			}
		})
	}
	wg.Wait()
	if a.policy("idle").window() {
		t.Fatal("lost concurrent observation")
	}
}
