package cluster_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/cluster"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestConditionalCommitAfterMove(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	a, b := postgrestest.Open(t), postgrestest.Open(t)
	dir := postgrestest.Open(t)
	c, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	s := cluster.NewService(c, reg)
	req := v1.CommitDecisionRequest_builder{StreamId: "11", Command: "order.add", CommandId: "k", Payload: []byte("one"), Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("1")}.Build()}}.Build()
	first, err := s.CommitDecision(ctx, req)
	if err != nil || first.GetVersion() != 1 || first.GetToken() == "" {
		t.Fatal(first, err)
	}
	for _, move := range []bool{false, true} {
		if move {
			if err := c.Add(ctx, "b", b); err != nil {
				t.Fatal(err)
			}
			if err := c.WaitRebalanced(ctx); err != nil {
				t.Fatal(err)
			}
		}
		again, err := s.CommitDecision(ctx, req)
		if err != nil || again.GetToken() != first.GetToken() {
			t.Fatal(again, err)
		}
		req.SetPayload([]byte("other"))
		if _, err := s.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
		req.SetPayload([]byte("one"))
	}
	req.SetCommandId("empty")
	req.SetEvents(nil)
	if _, err := s.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	req.SetRejection([]byte("rejected"))
	if _, err := s.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
}
