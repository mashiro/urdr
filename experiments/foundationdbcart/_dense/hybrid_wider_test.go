//go:build densesystem && hybridpropose

package main

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	wirepb "github.com/mashiro/urdr/experiments/foundationdbcart/_probe/wire/v1"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridWider(t *testing.T) {
	for _, name := range []string{"FDB_STAMPED", "FDB_HYBRID", "FDB_HEAD_PROBE", "FDB_RANGE_AUDIT", "HYBRID_PACKET", "HYBRID_WIDER"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	s := vectorServer{&readCounts{gateway: g}}
	ctx := t.Context()
	if packetClient(s, s).limit != 16 {
		t.Fatal("client width")
	}
	var commands []*v.CommitDecisionRequest
	for i := range 17 {
		commands = append(commands, decision(strconv.Itoa(i), "one", 0, 2))
	}
	submit := func(n int) (*wirepb.SubmitResponse, error) {
		return s.Submit(ctx, wirepb.SubmitRequest_builder{Commands: commands[:n]}.Build())
	}
	if _, err := submit(17); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("overflow", err)
	}
	out, err := submit(16)
	if err != nil || len(out.GetResults()) != 16 {
		t.Fatal(out, err)
	}
	var commit [10]byte
	for i, r := range out.GetResults() {
		token := r.GetDecision().GetToken()
		stamp, err := g.stamp(g.shard(strconv.Itoa(i)), token)
		if err != nil || stamp.UserVersion != uint16(i*2+1) || i > 0 && stamp.TransactionVersion != commit {
			t.Fatal(i, stamp, err)
		}
		commit = stamp.TransactionVersion
		replay, err := peer.CommitDecision(ctx, commands[i])
		if err != nil || !replay.GetReplayed() || replay.GetToken() != token {
			t.Fatal(i, replay, err)
		}
	}
	t.Setenv("HYBRID_WIDER", "0")
	if _, err := submit(9); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("default width", err)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
