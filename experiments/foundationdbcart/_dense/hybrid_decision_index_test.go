//go:build densesystem

package main

import (
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridDecisionIndex(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	ctx := t.Context()
	batch := func(a, b *v.CommitDecisionRequest) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: a}, {ctx: ctx, r: b}}, nil)
	}
	first := decision("a", "first", 0, 1)
	one := batch(first, decision("b", "first", 0, 1))
	if one[0].err != nil || one[1].err != nil {
		t.Fatal(one)
	}
	left, e1 := g.stamp(g.shard("a"), one[0].out.GetToken())
	right, e2 := g.stamp(g.shard("b"), one[1].out.GetToken())
	if e1 != nil || e2 != nil || left.TransactionVersion != right.TransactionVersion || left.UserVersion != 0 || right.UserVersion != 1 {
		t.Fatal(left, right, e1, e2)
	}
	if !g.index.absent("a", "new", 1) || g.index.absent("a", "first", 1) || peer.index.absent("a", "new", 1) {
		t.Fatal("incomplete or incorrect membership")
	}
	two := batch(decision("a", "new", 1, 1), decision("b", "empty", 1, 0))
	if two[0].out.GetVersion() != 2 || two[1].err != nil || !g.index.absent("b", "other", 2) {
		t.Fatal(two)
	}
	next, e := g.stamp(g.shard("a"), two[0].out.GetToken())
	if e != nil || string(next.Bytes()) <= string(left.Bytes()) || two[1].out.GetVersion() != 1 || two[1].out.GetToken() != "" {
		t.Fatal(next, e, two[1].out)
	}
	if g.index.skipped.Load() != 4 {
		t.Fatal(g.index.skipped.Load())
	}
	zero := decision("none", "only", 0, 0)
	if _, err := g.CommitDecision(ctx, zero); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("none", "another", 0, 0)); err != nil {
		t.Fatal(err)
	}
	if !g.index.absent("none", "third", 2) {
		t.Fatal("empty stream did not advance")
	}
	if out, err := peer.CommitDecision(ctx, zero); err != nil || !out.GetReplayed() {
		t.Fatal(out, err)
	}
	rejected := decision("a", "remote", 2, 0)
	rejected.SetRejection([]byte("denied"))
	prev, err := peer.CommitDecision(ctx, rejected)
	if err != nil || prev.GetReplayed() {
		t.Fatal(prev, err)
	}
	replay := batch(rejected, decision("b", "empty", 1, 0))
	if !replay[0].out.GetReplayed() || !replay[1].out.GetReplayed() || string(replay[0].out.GetRejection()) != "denied" {
		t.Fatal(replay)
	}
	first.SetPayload([]byte("changed"))
	mismatch := batch(first, decision("b", "more", 1, 1))
	if connect.CodeOf(mismatch[0].err) != connect.CodeInvalidArgument || mismatch[1].out.GetVersion() != 2 {
		t.Fatal(mismatch)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FDB_DECISION_INDEX", "0")
	if _, err := open(g.domain, "cart", g.source, 4); err == nil {
		t.Fatal("mixed formats")
	}
}

func TestHybridDecisionBound(t *testing.T) {
	last := newDecisionIndex(2)
	last.confirm("s", "late", 2)
	if last.absent("s", "late", 2) {
		t.Fatal("unseen prefix")
	}
	last.confirm("s", "first", 1)
	last.confirm("s", "second", 2)
	if last.absent("s", "second", 2) || last.absent("s", "first", 2) || !last.absent("s", "third", 2) {
		t.Fatal("wrong prefix")
	}
	last.confirm("s", "third", 3)
	if last.absent("s", "first", 3) || last.absent("s", "fourth", 3) {
		t.Fatal("unbounded history")
	}
}
