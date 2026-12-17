//go:build densesystem

package main

import (
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// TestHybridPreprobe exercises the cold schedule with a saturated local
// filter and a stale negative following a peer's no-event decision.
func TestHybridPreprobe(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	g.index.parallel = true
	ctx := t.Context()
	batch := func(a, b *v.CommitDecisionRequest) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: a}, {ctx: ctx, r: b}}, nil)
	}
	first := batch(decision("a", "initial", 0, 1), decision("b", "initial", 0, 1))
	if first[0].err != nil || first[1].err != nil {
		t.Fatal(first)
	}
	g.index.mu.Lock()
	k := g.index.streams["a"]
	k.bits = new(decisionBits)
	for i := range k.bits {
		k.bits[i] = ^uint64(0)
	}
	k.ids = nil
	g.index.mu.Unlock()
	reject := decision("b", "peer", 1, 0)
	reject.SetRejection([]byte("denied"))
	if _, err := peer.CommitDecision(ctx, reject); err != nil {
		t.Fatal(err)
	}
	got := batch(decision("a", "new", 1, 1), decision("b", "peer", 1, 1))
	if got[0].out.GetVersion() != 2 || !got[1].out.GetReplayed() || string(got[1].out.GetRejection()) != "denied" {
		t.Fatal(got)
	}
	if n := g.index.early.Load(); n != 1 {
		t.Fatalf("scheduled %d early reads, want one for saturated prefix", n)
	}
	replay := batch(decision("a", "initial", 2, 1), decision("b", "next", 1, 1))
	if !replay[0].out.GetReplayed() || replay[0].out.GetToken() != first[0].out.GetToken() || replay[1].out.GetVersion() != 2 {
		t.Fatal(replay)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
