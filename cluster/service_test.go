package cluster_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/cluster"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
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

func TestConfigurationErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ yaml, want string }{
		{"directory: {dsn: URDR_MISSING_TEST_DIRECTORY}", "URDR_MISSING_TEST_DIRECTORY"},
		{"directory: {dsn: 'postgres://secret@host'}", "directory.dsn"},
		{"directory: {dsn: DIR}\n---\ntoken: secret", "YAML"},
		{"directory: {dsn: DIR}\ndatabases: [{name: a, dsn: 'postgres://secret@host'}]", "databases[0].dsn"},
	} {
		path := t.TempDir() + "/config"
		if err := os.WriteFile(path, []byte("domain: carts\nstream_type: cart\nlisten: ':8080'\ninsecure: true\n"+tc.yaml), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := cluster.Open(t.Context(), path, true)
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("want %s without credentials, got %v", tc.want, err)
		}
	}
}

func TestMemberStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	a := postgrestest.Open(t)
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
	op := &cluster.Operator{Registry: reg}
	check := func(want string) {
		t.Helper()
		var buf strings.Builder
		if err := op.Status(ctx, &buf); err != nil || !strings.Contains(buf.String(), want) || strings.Contains(buf.String(), "secret") {
			t.Errorf("want %s, got %s %v", want, buf.String(), err)
		}
	}
	t.Setenv("DB_A", "postgres://secret@127.0.0.1:1/db")
	check("health=unavailable")
	t.Setenv("DB_A", a.Pool().Config().ConnString())
	batch, err := s.Pull(ctx, v1.PullRequest_builder{Subscriber: "test"}.Build())
	if err != nil || batch.GetGrantId() == "" {
		t.Fatal(err)
	}
	check("subscriber=\"test\" lag=1")
	if _, err := s.Ack(ctx, v1.AckRequest_builder{Subscriber: "test", GrantId: batch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	check("subscriber=\"test\" lag=0")

	t.Setenv("DB_A", "")
	check("health=missing-env")
	check("lag=unknown")
	t.Setenv("DB_A", dir.Pool().Config().ConnString())
	check("health=identity-mismatch")
}

type pinnedOwnerCluster struct {
	store.Cluster
	source string
	db     store.Store
}

func (p pinnedOwnerCluster) Owner(store.StreamRef) (string, store.Store, error) {
	return p.source, p.db, nil
}

func TestLookupDecisionRejectsRetiredOwner(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	c, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	// Find a stream ID owned by b so a is retired for its bucket.
	sourceB, err := b.Source(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sourceA, err := a.Source(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var movedID string
	for _, candidate := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"} {
		owner, _, err := c.Owner(store.StreamRef{Type: "order", ID: candidate})
		if err == nil && owner == sourceB {
			movedID = candidate
			break
		}
	}
	if movedID == "" {
		t.Fatal("no stream ID routed to member b")
	}

	// Point LookupDecision and ReadHistory at retired owner a (simulating stale route cache).
	staleSvc := cluster.NewService(pinnedOwnerCluster{Cluster: c, source: sourceA, db: a}, nil)
	if _, err := staleSvc.LookupDecision(ctx, v1.LookupDecisionRequest_builder{
		StreamType: "order", StreamId: movedID, Command: "order.add", CommandId: "k1",
	}.Build()); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("LookupDecision on retired owner returned %v, want Unavailable", err)
	}
	if _, err := staleSvc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamType: "order", StreamId: movedID,
	}.Build()); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("ReadHistory on retired owner returned %v, want Unavailable", err)
	}

	// Reject empty command or command ID.
	liveSvc := cluster.NewService(c, nil)
	if _, err := liveSvc.LookupDecision(ctx, v1.LookupDecisionRequest_builder{
		StreamType: "order", StreamId: movedID,
	}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("LookupDecision with empty command/id returned %v, want InvalidArgument", err)
	}
}
