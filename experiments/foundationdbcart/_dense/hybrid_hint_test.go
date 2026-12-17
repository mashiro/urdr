//go:build densesystem

package main

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridReadHint(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	ctx := t.Context()
	now := time.Now()
	g.now = func() time.Time { return now }
	g.hint = new(readHint)
	batch := func(a, b *v.CommitDecisionRequest, clock *writeClock) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: a}, {ctx: ctx, r: b}}, clock)
	}
	first := batch(decision("a", "first", 0, 1), decision("b", "first", 0, 1), nil)
	if first[0].err != nil || first[1].err != nil || g.hint.version(now) == 0 {
		t.Fatal("no committed version", first)
	}
	initial := g.hint.version(now)
	if g.hint.version(now.Add(time.Second)) != 0 {
		t.Fatal("expired version reused")
	}
	// This rejection changes the decision count but not the stream version.
	// The stale local view would accept the same ID as an append.
	reject := decision("a", "peer", 1, 0)
	reject.SetRejection([]byte("denied"))
	if _, err := peer.CommitDecision(ctx, reject); err != nil {
		t.Fatal(err)
	}
	var clock writeClock
	got := batch(decision("a", "peer", 1, 1), decision("b", "second", 1, 1), &clock)
	if clock.attempts < 2 || g.hint.used.Load() != 1 || !got[0].out.GetReplayed() || string(got[0].out.GetRejection()) != "denied" || got[1].out.GetVersion() != 2 {
		t.Fatal(clock, got[0].out, got[0].err, got[1].out)
	}
	if g.hint.version(now) <= initial {
		t.Fatal("no new version")
	}
	g.hint.observe(initial, now)
	if g.hint.version(now) <= initial {
		t.Fatal("late response rolled version back")
	}
	if _, err := peer.CommitDecision(ctx, decision("b", "peer", 2, 1)); err != nil {
		t.Fatal(err)
	}
	conflict := batch(decision("b", "stale", 2, 1), decision("a", "new", 1, 1), nil)
	if connect.CodeOf(conflict[0].err) != connect.CodeAborted || conflict[1].out.GetVersion() != 2 {
		t.Fatal(conflict)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}

// A single write can finish without advancing the group's observation.
func TestHybridHintBehind(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	ctx := t.Context()
	now := time.Now()
	g.now = func() time.Time { return now }
	g.hint = new(readHint)
	batch := func(b uint64, c *writeClock) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: decision("a", "first", 0, 1)}, {ctx: ctx, r: decision("b", "second", b, 1)}}, c)
	}
	seed := g.commitStampedGroup([]*job{{ctx: ctx, r: decision("c", "first", 0, 1)}, {ctx: ctx, r: decision("d", "first", 0, 1)}}, nil)
	if seed[0].err != nil || seed[1].err != nil {
		t.Fatal(seed)
	}
	if _, err := peer.CommitDecision(ctx, decision("b", "first", 0, 1)); err != nil {
		t.Fatal(err)
	}
	var clock writeClock
	got := batch(1, &clock)
	if got[0].out.GetVersion() != 1 || got[1].out.GetVersion() != 2 || clock.committed.IsZero() || clock.attempts < 2 || g.hint.used.Load() != 1 {
		t.Fatal("lost group after stale read", clock, got)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
