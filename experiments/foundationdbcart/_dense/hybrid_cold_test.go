//go:build densesystem

package main

import (
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridColdRead(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	g.index.parallel = true
	ctx := t.Context()
	first := decision("cold", "first", 0, 1)
	original, err := peer.CommitDecision(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	batch := func(a, b *v.CommitDecisionRequest) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: a}, {ctx: ctx, r: b}}, nil)
	}
	// The peer owns the first prefix. A warm stream in the same packet
	// must still benefit from the verified local index.
	if _, err := g.CommitDecision(ctx, decision("warm", "first", 0, 1)); err != nil {
		t.Fatal(err)
	}
	one := batch(decision("cold", "second", 1, 1), decision("warm", "second", 1, 1))
	if one[0].out.GetVersion() != 2 || one[1].out.GetVersion() != 2 || g.index.early.Load() != 1 || g.index.skipped.Load() != 1 {
		t.Fatal(one)
	}
	first.SetExpectedVersion(2)
	replay := batch(first, decision("new", "first", 0, 1))
	if !replay[0].out.GetReplayed() || replay[0].out.GetToken() != original.GetToken() || replay[1].out.GetVersion() != 1 || g.index.early.Load() != 2 {
		t.Fatal(replay)
	}
	first.SetPayload([]byte("different"))
	mismatch := batch(first, decision("warm", "third", 2, 1))
	if connect.CodeOf(mismatch[0].err) != connect.CodeInvalidArgument || mismatch[1].out.GetVersion() != 3 {
		t.Fatal(mismatch)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}
