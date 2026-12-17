//go:build densesystem

package main

import (
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"testing"
	"time"
)

func TestHybridMixedHead(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	now := time.Now()
	g.now = func() time.Time { return now }
	cache := &headCache{mixed: true}
	g.hint = &readHint{heads: cache}
	ctx := t.Context()
	batch := func(a, b *v.CommitDecisionRequest) groupResults {
		got := g.commitStampedGroup([]*job{{ctx: ctx, r: a}, {ctx: ctx, r: b}}, nil)
		if got[0].err != nil || got[1].err != nil {
			t.Fatal(got[0].err, got[1].err)
		}
		return got
	}
	batch(decision("a", "first", 0, 1), decision("b", "first", 0, 1))
	// A different gateway writes to the older head before the next pair.
	reject := decision("a", "peer", 1, 0)
	reject.SetRejection([]byte("no"))
	if _, err := peer.CommitDecision(ctx, reject); err != nil {
		t.Fatal(err)
	}
	batch(decision("c", "first", 0, 1), decision("d", "first", 0, 1))
	got := batch(decision("a", "peer", 1, 1), decision("d", "fresh", 1, 1))
	if cache.hits.Load() != 1 || !got[0].out.GetReplayed() || string(got[0].out.GetRejection()) != "no" || got[1].out.GetVersion() != 2 {
		t.Fatal(cache.hits.Load(), got)
	}
	now = now.Add(time.Second)
	batch(decision("c", "next", 1, 1), decision("d", "next", 2, 1))
	if cache.hits.Load() != 1 {
		t.Fatal("expired head reused")
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
