//go:build densesystem && hybridpropose

package main

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	wirepb "github.com/mashiro/urdr/experiments/foundationdbcart/_probe/wire/v1"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridVector(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	g, _ := pair(t, 1)
	rpc := &readCounts{gateway: g}
	server := httptest.NewServer(vectorHandler(rpc))
	defer server.Close()
	c := newVector(server.URL, server.Client())
	c.limit, c.wait = 2, time.Second
	ctx := t.Context()
	aborted := make(chan error, 1)
	go func() { _, err := c.CommitDecision(ctx, decision("a", "stale", 9, 1)); aborted <- err }()
	out, err := c.CommitDecision(ctx, decision("b", "first", 0, 1))
	if err != nil || out.GetVersion() != 1 || out.GetToken() == "" || connect.CodeOf(<-aborted) != connect.CodeAborted || c.calls.Load() != 1 {
		t.Fatal(out, err, c.calls.Load())
	}
	c.wait = time.Millisecond
	rpc.lose.Store(true)
	if _, err := c.CommitDecision(ctx, decision("b", "second", 1, 1)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	replay, err := c.CommitDecision(ctx, decision("b", "second", 1, 1))
	if err != nil || !replay.GetReplayed() || replay.GetVersion() != 2 || replay.GetToken() == "" {
		t.Fatal(replay, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.CommitDecision(canceled, decision("b", "third", 2, 1)); err == nil || rpc.commits.Load() != 4 {
		t.Fatal(err, rpc.commits.Load())
	}
	if _, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "b"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}

type brokenVector struct{ results []*wirepb.Result }

func (b brokenVector) Submit(context.Context, *wirepb.SubmitRequest) (*wirepb.SubmitResponse, error) {
	return wirepb.SubmitResponse_builder{Results: b.results}.Build(), nil
}

func TestHybridVectorMissingResult(t *testing.T) {
	for _, results := range [][]*wirepb.Result{nil, {{}}, {{}, {}}} {
		c := &vectorClient{submit: brokenVector{results}, limit: 1, wait: time.Second}
		if _, err := c.CommitDecision(t.Context(), decision("x", "one", 0, 1)); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(err)
		}
	}
}
