//go:build densesystem

package main

import (
	"bytes"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestHybridOutcomeOrder(t *testing.T) {
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_SMALL_HEAD", "1")
	t.Setenv("FDB_COMMAND_FIRST", "1")
	g, peer := pair(t, 4)
	if !bytes.Equal(g.key("outcome", "a", "z"), g.familyKey("outcome", "z", "a")) {
		t.Fatal("command must precede stream")
	}
	ctx := t.Context()
	for _, id := range []string{"a", "z"} {
		req := decision(id, "z", 0, 1)
		out, err := g.CommitDecision(ctx, req)
		if err != nil || out.GetReplayed() {
			t.Fatal(out, err)
		}
		if _, err := peer.CommitDecision(ctx, decision(id, "a", 1, 1)); err != nil {
			t.Fatal(err)
		}
		again, err := peer.CommitDecision(ctx, req)
		if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
			t.Fatal(again, err)
		}
		req.SetPayload([]byte("changed"))
		if _, err := peer.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
	}
	t.Setenv("FDB_COMMAND_FIRST", "0")
	if _, err := open(t.Name(), "cart", "source-"+t.Name(), 4); err == nil {
		t.Fatal("opened command-first outcomes as stream-first")
	}
}
