//go:build densesystem

package main

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestHybridDecisionSummary(t *testing.T) {
	d := newDecisionIndex(512)
	d.summarize = true
	for n := 1; n <= 4096; n++ {
		d.confirm("busy", strconv.Itoa(n), uint64(n))
		if d.size > 512 {
			t.Fatal("overflow", d.size)
		}
	}
	if d.size != 512 || d.streams["busy"] == nil || d.streams["busy"].ids != nil {
		t.Fatal("lost the bounded prefix", d.size)
	}
	for n := 1; n <= 4096; n++ {
		if d.absent("busy", strconv.Itoa(n), 4096) {
			t.Fatal("forgot an earlier outcome", n)
		}
	}
	negatives := 0
	for n := 4097; n <= 5120; n++ {
		id := strconv.Itoa(n)
		if d.absent("busy", id, 4097) {
			t.Fatal("accepted an incomplete prefix")
		}
		if d.absent("busy", id, 4096) {
			negatives++
		}
	}
	if negatives == 0 {
		t.Fatal("all probes fell back")
	}
	// Even a fully saturated filter cannot authorize a false negative.
	for i := range d.streams["busy"].bits {
		d.streams["busy"].bits[i] = ^uint64(0)
	}
	if d.absent("busy", "new", 4096) {
		t.Fatal("saturation bypassed full lookup")
	}
	d.confirm("another", "first", 1)
	if d.absent("busy", "new", 4096) || !d.absent("another", "new", 1) || d.size != 1 {
		t.Fatal("invalid eviction")
	}
}

// TestHybridSummaryReplay crosses the real promotion threshold before
// another gateway records a decision with no event on the same stream.
func TestHybridSummaryReplay(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	g.index.summarize = true
	ctx := t.Context()
	first := decision("a", "first", 0, 1)
	initial, err := g.CommitDecision(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < decisionWords; i++ {
		out, err := g.CommitDecision(ctx, decision("a", strconv.Itoa(i), 1, 0))
		if err != nil || out.GetVersion() != 1 || out.GetReplayed() {
			t.Fatal(i, out, err)
		}
	}
	if g.index.streams["a"].bits == nil {
		t.Fatal("missing filter")
	}
	batch := func(key string) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: first}, {ctx: ctx, r: decision("b", key, 0, 0)}}, nil)
	}
	replay := batch("one")
	if replay[0].err != nil || !replay[0].out.GetReplayed() || replay[0].out.GetToken() != initial.GetToken() || replay[1].err != nil {
		t.Fatal(replay)
	}
	first.SetPayload([]byte("different"))
	if got := batch("two"); connect.CodeOf(got[0].err) != connect.CodeInvalidArgument || got[1].err != nil {
		t.Fatal(got)
	}
	reject := decision("a", "peer", 1, 0)
	reject.SetRejection([]byte("denied"))
	if _, err := peer.CommitDecision(ctx, reject); err != nil {
		t.Fatal(err)
	}
	got := g.commitStampedGroup([]*job{{ctx: ctx, r: decision("a", "peer", 1, 1)}, {ctx: ctx, r: decision("b", "three", 0, 1)}}, nil)
	if got[0].err != nil || !got[0].out.GetReplayed() || string(got[0].out.GetRejection()) != "denied" || got[1].out.GetVersion() != 1 {
		t.Fatal(got)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
