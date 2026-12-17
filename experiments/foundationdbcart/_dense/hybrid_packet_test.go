//go:build densesystem && hybridpropose

package main

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	wirepb "github.com/mashiro/urdr/experiments/foundationdbcart/_probe/wire/v1"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridPacket(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("HYBRID_PACKET", "1")
	g, peer := pair(t, 4)
	var phases hybridWriteTimes
	s := vectorServer{&readCounts{gateway: g, observeWrite: phases.record}}
	ctx := t.Context()
	submit := func(a, b *v.CommitDecisionRequest) []*wirepb.Result {
		x, err := s.Submit(ctx, wirepb.SubmitRequest_builder{Commands: []*v.CommitDecisionRequest{a, b}}.Build())
		if err != nil || len(x.GetResults()) != 2 {
			t.Fatal(x, err)
		}
		return x.GetResults()
	}
	var other string
	for i := range 100 {
		other = strconv.Itoa(i)
		if g.shard(other) != g.shard("a") {
			break
		}
	}
	if g.shard(other) == g.shard("a") {
		t.Fatal("need two shards")
	}
	a, b := decision("a", "first", 0, 2), decision(other, "first", 0, 3)
	x := submit(a, b)
	sa, ea := g.stamp(g.shard("a"), x[0].GetDecision().GetToken())
	sb, eb := g.stamp(g.shard(other), x[1].GetDecision().GetToken())
	if ea != nil || eb != nil || sa.TransactionVersion != sb.TransactionVersion || sa.UserVersion != 1 || sb.UserVersion != 4 {
		t.Fatal(sa, sb, ea, eb)
	}
	for i, r := range []*v.CommitDecisionRequest{a, b} {
		got, err := peer.CommitDecision(ctx, r)
		if err != nil || !got.GetReplayed() || got.GetToken() != x[i].GetDecision().GetToken() {
			t.Fatal(got, err)
		}
	}
	if got := phases.take(); got[0] != 2 || got[5] != 0 || got[6] != 0 {
		t.Fatal("initial group", got)
	}
	submit(a, b)
	if got := phases.take(); got[0] != 0 || got[5] != 2 || got[6] != 0 {
		t.Fatal("replayed group", got)
	}
	stale := submit(decision("a", "old", 0, 1), decision(other, "new", 3, 1))
	if stale[0].GetFailure().GetCode() != uint32(connect.CodeAborted) || stale[1].GetDecision().GetVersion() != 4 {
		t.Fatal(stale)
	}
	if got := phases.take(); got[0] != 0 || got[5] != 0 || got[6] != 1 {
		t.Fatal("one successful fallback", got)
	}
	invalid := submit(decision("", "x", 0, 1), decision("c", "one", 0, 1))
	if invalid[0].GetFailure().GetCode() != uint32(connect.CodeInvalidArgument) || invalid[1].GetDecision().GetVersion() != 1 {
		t.Fatal(invalid)
	}
	dup := submit(decision("d", "x", 0, 1), decision("d", "y", 0, 1))
	if dup[0].HasDecision() == dup[1].HasDecision() {
		t.Fatal(dup)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
