package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"math"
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

func TestRoundTripBucketMoveAfterDelete(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b, c3 := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}

	// Create streams with snapshots on founding member a across multiple buckets.
	appendedByID := map[string]store.Record{}
	for _, id := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"} {
		ref := store.StreamRef{Type: "order", ID: id}
		recs, err := a.Append(ctx, store.Append{
			Writes: []store.Write{{Stream: ref, Expected: 0, Events: []store.NewEvent{{Case: "added", Data: []byte("1")}}}},
			Snapshots: []store.SnapshotWrite{{
				Stream: ref, StateVersion: "v1", Snapshot: store.Snapshot{Version: 1, Data: []byte(`{"n":1}`)},
			}},
		}, nil)
		if err != nil || len(recs) != 1 {
			t.Fatalf("append %s on a: %v %v", id, recs, err)
		}
		appendedByID[id] = recs[0]
	}

	// Move half the buckets from a -> b.
	if err := reg.Add(ctx, "b", "DB_B"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err := cl.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	sourceA, err := a.Source(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sourceB, err := b.Source(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var movedID string
	for id := range appendedByID {
		owner, _, err := cl.Owner(store.StreamRef{Type: "order", ID: id})
		if err == nil && owner == sourceB {
			movedID = id
			break
		}
	}
	if movedID == "" {
		t.Fatal("no stream ID routed to member b")
	}
	ref := store.StreamRef{Type: "order", ID: movedID}

	// On retired cell a after moving a -> b, snapshot reads must also fail with ErrMoving.
	if _, _, _, err := a.LoadFromSnapshot(ctx, ref, "v1", 0); !errors.Is(err, postgres.ErrMoving) {
		t.Fatalf("LoadFromSnapshot on retired bucket cell a = %v, want ErrMoving", err)
	}
	if _, _, err := a.LoadSnapshot(ctx, ref, "v1", 0); !errors.Is(err, postgres.ErrMoving) {
		t.Fatalf("LoadSnapshot on retired bucket cell a = %v, want ErrMoving", err)
	}

	// Delete the stream on b, then retire b so its bucket moves back b -> a.
	if err := b.Delete(ctx, ref, nil); err != nil {
		t.Fatal(err)
	}
	if err := reg.Remove(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	for {
		done, err := reg.Archive(ctx, "b", b)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := cl.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if owner, _, err := cl.Owner(ref); err != nil || owner != sourceA {
		t.Fatalf("owner after draining b = %q (%v), want %q", owner, err, sourceA)
	}

	// On a (former owner), deleted events and snapshots must not resurrect.
	if recs, err := store.Collect(a.Load(ctx, ref, store.Range{})); err != nil || len(recs) != 0 {
		t.Fatalf("Load after round-trip delete = %v, %v; want empty", recs, err)
	}
	if _, hasSnap, tail, err := a.LoadFromSnapshot(ctx, ref, "v1", 0); err != nil || hasSnap || len(tail) != 0 {
		t.Fatalf("LoadFromSnapshot after round-trip delete = hasSnap:%v tail:%v err:%v; want empty", hasSnap, tail, err)
	}
	if _, hasSnap, err := a.LoadSnapshot(ctx, ref, "v1", 0); err != nil || hasSnap {
		t.Fatalf("LoadSnapshot after round-trip delete = hasSnap:%v err:%v; want none", hasSnap, err)
	}
	if _, err := a.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: 0, Events: []store.NewEvent{{Case: "added", Data: []byte("2")}}}}}, nil); !errors.Is(err, store.ErrDeleted) {
		t.Fatalf("Append after round-trip delete = %v, want ErrDeleted", err)
	}
	// Original log on a remains intact for delivery/archive.
	orig := appendedByID[movedID]
	origLog, err := a.ReadShardAfter(ctx, orig.Shard, orig.Seq-1, 1)
	if err != nil || len(origLog) != 1 || origLog[0].Seq != orig.Seq {
		t.Fatalf("original log on a = %v, %v; want immutable record at %v", origLog, err, orig.Key())
	}

	// Moving the bucket away from a again (a -> c3) must succeed without copyStream failing on leftover events.
	if err := reg.Add(ctx, "c3", "DB_C3"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Add(ctx, "c3", c3); err != nil {
		t.Fatal(err)
	}
	if err := cl.WaitRebalanced(ctx); err != nil {
		t.Fatalf("subsequent move after round-trip delete failed: %v", err)
	}
}

func TestPassedValidatesSourceShardAndHead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)
	out, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
		StreamId: "11", Command: "order.add", CommandId: "k1",
		Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("1")}.Build()},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	srcA, err := a.Source(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, localPos, err := store.PositionSource(out.GetToken())
	if err != nil {
		t.Fatal(err)
	}
	key, err := store.ParseEventKey(localPos)
	if err != nil {
		t.Fatal(err)
	}

	// Empty token, unknown source, out-of-range shard, and ahead-of-head seq must be rejected.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"empty", ""},
		{"foreign_source", store.ScopePosition("foreign-db", "0:1")},
		{"shard_out_of_range", store.ScopePosition(srcA, "99:1")},
		{"ahead_of_head", store.ScopePosition(srcA, fmt.Sprintf("%d:%d", key.Shard, key.Seq+5))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "sub", Token: tc.token}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("Passed(%s) = %v, want InvalidArgument", tc.name, err)
			}
		})
	}

	// Valid unacked token returns Passed=false; after Pull+Ack it returns Passed=true.
	res, err := svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build())
	if err != nil || res.GetPassed() {
		t.Fatalf("before ack: %v %v", res, err)
	}
	batch, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "sub"}.Build())
	if err != nil || len(batch.GetRecords()) != 1 {
		t.Fatalf("pull: %v %v", batch, err)
	}
	if _, err := svc.Ack(ctx, v1.AckRequest_builder{Subscriber: "sub", GrantId: batch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	res, err = svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build())
	if err != nil || !res.GetPassed() {
		t.Fatalf("after ack: %v %v", res, err)
	}
}

func TestDeliveryAndArchiveHandleDeletedStreamGaps(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)

	// Find two stream IDs on the same shard.
	firstID := "gap-1"
	firstRef := store.StreamRef{Type: "order", ID: firstID}
	targetShard := store.Shard(firstRef, a.Shards())
	var secondID string
	for i := 2; i < 10000; i++ {
		cand := fmt.Sprintf("gap-%d", i)
		if store.Shard(store.StreamRef{Type: "order", ID: cand}, a.Shards()) == targetShard {
			secondID = cand
			break
		}
	}
	if secondID == "" {
		t.Fatal("failed to find colliding shard stream")
	}

	// Append to both on founding DB a, then delete firstID to create a seq=1 gap before enrollment.
	if _, err := a.Append(ctx, store.Append{Writes: []store.Write{{Stream: firstRef, Expected: 0, Events: []store.NewEvent{{Case: "added", Data: []byte("1")}}}}}, nil); err != nil {
		t.Fatal(err)
	}
	secondRef := store.StreamRef{Type: "order", ID: secondID}
	kept, err := a.Append(ctx, store.Append{Writes: []store.Write{{Stream: secondRef, Expected: 0, Events: []store.NewEvent{{Case: "added", Data: []byte("2")}}}}}, nil)
	if err != nil || len(kept) != 1 || kept[0].Seq != 2 {
		t.Fatalf("append second: %v %v", kept, err)
	}
	if err := a.Delete(ctx, firstRef, nil); err != nil {
		t.Fatal(err)
	}

	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)
	srcA, err := a.Source(ctx)
	if err != nil {
		t.Fatal(err)
	}
	keptToken := store.ScopePosition(srcA, kept[0].Key().String())

	// Pull and Ack must cross the seq=1 gap cleanly on live DB a.
	batch, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "live-sub"}.Build())
	if err != nil || len(batch.GetRecords()) != 1 || batch.GetRecords()[0].GetPosition() != keptToken {
		t.Fatalf("live pull across gap: %v %v", batch, err)
	}
	if _, err := svc.Ack(ctx, v1.AckRequest_builder{Subscriber: "live-sub", GrantId: batch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if res, err := svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "live-sub", Token: keptToken}.Build()); err != nil || !res.GetPassed() {
		t.Fatalf("live Passed across gap: %v %v", res, err)
	}

	// Add b, drain a, and Archive a despite the deleted-stream gap.
	if err := reg.Add(ctx, "b", "DB_B"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err := cl.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reg.Remove(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	for {
		done, err := reg.Archive(ctx, "a", a)
		if err != nil {
			t.Fatalf("Archive failed on deleted-stream gap: %v", err)
		}
		if done {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}

	// A new subscriber pulling from archived source a must also succeed across the gap.
	archBatch, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "arch-sub"}.Build())
	if err != nil || len(archBatch.GetRecords()) != 1 || archBatch.GetRecords()[0].GetPosition() != keptToken {
		t.Fatalf("archived pull across gap: %v %v", archBatch, err)
	}
	if _, err := svc.Ack(ctx, v1.AckRequest_builder{Subscriber: "arch-sub", GrantId: archBatch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if res, err := svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "arch-sub", Token: keptToken}.Build()); err != nil || !res.GetPassed() {
		t.Fatalf("archived Passed across gap: %v %v", res, err)
	}
}

func TestDeliverySupportsMoreThanDefaultShards(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir := postgrestest.Open(t)
	aPool := postgrestest.Pool(t)
	a := postgres.New(aPool, postgres.WithShards(96))
	if err := a.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)

	// Find a stream ID hashing to shard >= 64.
	var highShardID string
	for i := range 1000 {
		cand := fmt.Sprintf("hi-%d", i)
		if store.Shard(store.StreamRef{Type: "order", ID: cand}, 96) >= 64 {
			highShardID = cand
			break
		}
	}
	if highShardID == "" {
		t.Fatal("failed to find stream ID for shard >= 64")
	}
	out, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
		StreamId: highShardID, Command: "order.add", CommandId: "k1",
		Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("1")}.Build()},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "sub"}.Build())
	if err != nil || len(batch.GetRecords()) != 1 || batch.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatalf("pull for shard >= 64: %v %v", batch, err)
	}
	if _, err := svc.Ack(ctx, v1.AckRequest_builder{Subscriber: "sub", GrantId: batch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if res, err := svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build()); err != nil || !res.GetPassed() {
		t.Fatalf("Passed for shard >= 64: %v %v", res, err)
	}
}

func TestReadHistoryPinnedThroughAndBounds(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	svc := cluster.NewService(cl, nil)

	events := make([]*v1.DecidedEvent, 300)
	for i := range events {
		events[i] = v1.DecidedEvent_builder{EventCase: "added", Data: []byte("1")}.Build()
	}
	if _, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
		StreamId: "long-1", Command: "order.add", CommandId: "seed-300", Events: events,
	}.Build()); err != nil {
		t.Fatal(err)
	}

	// Pinned through_version well below stream head must return exactly 1..10.
	page, err := svc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamType: "order", StreamId: "long-1", AfterVersion: 0, ThroughVersion: 10,
	}.Build())
	if err != nil || page.GetThroughVersion() != 10 || len(page.GetRecords()) != 10 || page.GetRecords()[9].GetVersion() != 10 {
		t.Fatalf("pinned ReadHistory(0..10) = through:%d len:%d err:%v", page.GetThroughVersion(), len(page.GetRecords()), err)
	}

	// Verify EXPLAIN ANALYZE stops at ~10 rows rather than scanning all 300.
	ref := store.StreamRef{Type: "order", ID: "long-1"}
	shard := store.Shard(ref, a.Shards())
	rows, err := a.Pool().Query(ctx, `EXPLAIN (ANALYZE, FORMAT TEXT)
		WITH active AS (SELECT EXISTS (SELECT 1 FROM urdr_partitions WHERE stream_type = $2 AND stream_id = urdr_partition_id($3) AND state = 'active') AS ok),
		head AS (
			SELECT CASE WHEN NOT active.ok THEN -1::INT8 WHEN $5::INT8 > 0 THEN $5::INT8 ELSE 0 END AS v, active.ok FROM active
		)
		SELECT 0::INT2 AS kind, ''::text AS origin, head.v AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::text AS event_case FROM head
		UNION ALL
		SELECT 1::INT2 AS kind, h.origin, h.version, h.seq, h.data, h.event_case
		FROM (
			SELECT origin, version, seq, data, event_case
			FROM (SELECT shard,seq,stream_type,stream_id,version,event_case,data,''::text AS origin FROM urdr_events
			      UNION ALL SELECT shard,seq,stream_type,stream_id,version,event_case,data,origin FROM urdr_imports) AS history
			WHERE (SELECT ok FROM head) AND shard = $1 AND stream_type = $2 AND stream_id = $3
			  AND NOT EXISTS (SELECT 1 FROM urdr_deleted WHERE shard = $1 AND stream_type = $2 AND stream_id = $3)
			  AND version > $4 AND version <= (SELECT v FROM head)
			ORDER BY version ASC LIMIT $6
		) h ORDER BY kind, version`, shard, "order", "long-1", int64(0), int64(10), 256)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var planLines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		planLines = append(planLines, line)
	}
	fullPlan := strings.Join(planLines, "\n")
	if strings.Contains(fullPlan, "rows=300") {
		t.Errorf("ReadHistoryPage scanned all 300 rows instead of bounding by through_version:\n%s", fullPlan)
	}

	// after > head and after > MaxInt64 must both return InvalidArgument.
	if _, err := svc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamType: "order", StreamId: "long-1", AfterVersion: 301,
	}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("after > head returned %v, want InvalidArgument", err)
	}
	if _, err := svc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamType: "order", StreamId: "long-1", AfterVersion: uint64(math.MaxInt64) + 1,
	}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("after > MaxInt64 returned %v, want InvalidArgument", err)
	}
}

func TestDeliveryAdvancesDeletedTail(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)

	// Find two stream IDs on the same shard.
	firstID := "tail-1"
	targetShard := store.Shard(store.StreamRef{Type: "order", ID: firstID}, a.Shards())
	var secondID string
	for i := 2; i < 10000; i++ {
		cand := fmt.Sprintf("tail-%d", i)
		if store.Shard(store.StreamRef{Type: "order", ID: cand}, a.Shards()) == targetShard {
			secondID = cand
			break
		}
	}
	if secondID == "" {
		t.Fatal("failed to find colliding shard stream")
	}
	out1, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
		StreamId: firstID, Command: "order.add", CommandId: "t1",
		Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("1")}.Build()},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	out2, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
		StreamId: secondID, Command: "order.add", CommandId: "t2",
		Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("2")}.Build()},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	// Delete the tail stream (seq=2) before the subscriber pulls.
	if err := a.Delete(ctx, store.StreamRef{Type: "order", ID: secondID}, nil); err != nil {
		t.Fatal(err)
	}

	// First Pull delivers seq=1; Ack advances ack to 1.
	batch, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "sub"}.Build())
	if err != nil || len(batch.GetRecords()) != 1 || batch.GetRecords()[0].GetPosition() != out1.GetToken() {
		t.Fatalf("first pull: %v %v", batch, err)
	}
	if _, err := svc.Ack(ctx, v1.AckRequest_builder{Subscriber: "sub", GrantId: batch.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}

	// Next Pull sees no live events past ack=1 and advances ack past the deleted tail (seq=2).
	empty, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "sub"}.Build())
	if err != nil || empty.GetGrantId() != "" {
		t.Fatalf("second pull: %v %v", empty, err)
	}
	if res, err := svc.Passed(ctx, v1.PassedRequest_builder{Subscriber: "sub", Token: out2.GetToken()}.Build()); err != nil || !res.GetPassed() {
		t.Fatalf("Passed on deleted tail after pull = %v, %v; want Passed=true", res, err)
	}
}

func TestClusterHistoryReplayRenewAndRetention(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir := postgrestest.Open(t)
	a, b := postgrestest.Open(t, postgres.WithOutcomeRetention(time.Hour)), postgrestest.Open(t, postgres.WithOutcomeRetention(time.Hour))
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 12}, map[string]*postgres.Store{"a": a, "b": b})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A", "b": "DB_B"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)

	// Commit 5 events to stream "h1" plus events on multiple streams so both a and b have logs.
	for i := range 5 {
		if _, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
			StreamId: "h1", ExpectedVersion: uint64(i), Command: "order.add", CommandId: fmt.Sprintf("hk-%d", i),
			RunId: "run-1", CorrelationId: "corr-1", Actor: "alice",
			Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte(fmt.Sprintf("v%d", i+1))}.Build()},
		}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 12 {
		id := fmt.Sprintf("other-%d", i)
		if _, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
			StreamId: id, Command: "order.add", CommandId: "generated/" + id, EphemeralOutcome: true,
			Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("x")}.Build()},
		}.Build()); err != nil {
			t.Fatal(err)
		}
	}

	// Verify ascending ReadStreamPage preserves metadata and sets More accurately.
	asc, err := svc.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{StreamId: "h1", AfterVersion: 1, Limit: 2}.Build())
	if err != nil || len(asc.GetRecords()) != 2 || !asc.GetMore() || asc.GetRecords()[0].GetVersion() != 2 || asc.GetRecords()[1].GetVersion() != 3 || asc.GetRecords()[0].GetActor() != "alice" {
		t.Fatalf("asc ReadStreamPage = %v, %v", asc, err)
	}
	// Verify reverse ReadStreamPage (HistoryBefore) returns newest-first pages.
	rev1, err := svc.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{StreamId: "h1", Limit: 2, Reverse: true}.Build())
	if err != nil || len(rev1.GetRecords()) != 2 || !rev1.GetMore() || rev1.GetRecords()[0].GetVersion() != 5 || rev1.GetRecords()[1].GetVersion() != 4 {
		t.Fatalf("rev1 ReadStreamPage = %v, %v", rev1, err)
	}
	rev2, err := svc.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{StreamId: "h1", BeforeVersion: 4, Limit: 2, Reverse: true}.Build())
	if err != nil || len(rev2.GetRecords()) != 2 || !rev2.GetMore() || rev2.GetRecords()[0].GetVersion() != 3 || rev2.GetRecords()[1].GetVersion() != 2 {
		t.Fatalf("rev2 ReadStreamPage = %v, %v", rev2, err)
	}
	rev3, err := svc.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{StreamId: "h1", BeforeVersion: 2, Limit: 2, Reverse: true}.Build())
	if err != nil || len(rev3.GetRecords()) != 1 || rev3.GetMore() || rev3.GetRecords()[0].GetVersion() != 1 {
		t.Fatalf("rev3 ReadStreamPage = %v, %v", rev3, err)
	}

	// Verify RenewGrant extends active grants and rejects unknown/expired grants.
	pulled, err := svc.Pull(ctx, v1.PullRequest_builder{Subscriber: "renewer"}.Build())
	if err != nil || pulled.GetGrantId() == "" {
		t.Fatalf("Pull = %v, %v", pulled, err)
	}
	renewed, err := svc.RenewGrant(ctx, v1.RenewGrantRequest_builder{Subscriber: "renewer", GrantId: pulled.GetGrantId()}.Build())
	if err != nil || renewed.GetGrantId() != pulled.GetGrantId() {
		t.Fatalf("RenewGrant = %v, %v", renewed, err)
	}
	if _, err := svc.Ack(ctx, v1.AckRequest_builder{Subscriber: "renewer", GrantId: renewed.GetGrantId()}.Build()); err != nil {
		t.Fatalf("Ack after renew = %v", err)
	}
	if _, err := svc.RenewGrant(ctx, v1.RenewGrantRequest_builder{Subscriber: "renewer", GrantId: renewed.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("RenewGrant after Ack = %v, want Aborted", err)
	}

	// Retire and archive member b, then verify CaptureReplay + ReadReplay reads all 17 events across live a and archived b.
	if err := reg.Remove(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if err := cl.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	for {
		done, err := reg.Archive(ctx, "b", b)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	cl.Detach("b")

	capRes, err := svc.CaptureReplay(ctx, v1.CaptureReplayRequest_builder{StreamType: "order"}.Build())
	if err != nil || len(capRes.GetCuts()) == 0 {
		t.Fatalf("CaptureReplay = %v, %v", capRes, err)
	}
	seen := map[string]bool{}
	for _, cut := range capRes.GetCuts() {
		after := ""
		for {
			page, err := svc.ReadReplay(ctx, v1.ReadReplayRequest_builder{
				StreamType:    "order",
				Source:        cut.GetSource(),
				Shard:         cut.GetShard(),
				AfterPosition: after,
				EndPosition:   cut.GetEndPosition(),
				Limit:         2,
			}.Build())
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range page.GetRecords() {
				if seen[rec.GetPosition()] {
					t.Fatalf("duplicate replay position %s", rec.GetPosition())
				}
				seen[rec.GetPosition()] = true
			}
			if page.GetDone() {
				break
			}
			after = page.GetNextPosition()
		}
	}
	if len(seen) != 17 {
		t.Fatalf("replayed %d unique events across live + archived cells, want 17", len(seen))
	}

	// Verify ephemeral outcomes use the "g." prefix and PurgePoolOutcomes prunes
	// only aged ephemeral rows when explicit retention is 0, then prunes aged
	// explicit rows when explicit retention is enabled.
	var genCount, expCount int
	if err := a.Pool().QueryRow(ctx, `SELECT count(*) FILTER (WHERE key LIKE 'g.%'), count(*) FILTER (WHERE key NOT LIKE 'g.%') FROM urdr_commands`).Scan(&genCount, &expCount); err != nil {
		t.Fatal(err)
	}
	if genCount != 12 || expCount != 5 {
		t.Fatalf("urdr_commands counts: ephemeral=%d explicit=%d, want 12 and 5", genCount, expCount)
	}
	// Backdate all outcomes by 2 hours, then run ephemeral-only purge (retention=0, ephemeral=1h).
	if _, err := a.Pool().Exec(ctx, `UPDATE urdr_commands SET recorded_at = now() - interval '2 hours'`); err != nil {
		t.Fatal(err)
	}
	if err := cluster.PurgePoolOutcomes(ctx, a.Pool(), 0, time.Hour); err != nil {
		t.Fatalf("PurgePoolOutcomes(ephemeral) = %v", err)
	}
	if err := a.Pool().QueryRow(ctx, `SELECT count(*) FILTER (WHERE key LIKE 'g.%'), count(*) FILTER (WHERE key NOT LIKE 'g.%') FROM urdr_commands`).Scan(&genCount, &expCount); err != nil {
		t.Fatal(err)
	}
	if genCount != 0 || expCount != 5 {
		t.Fatalf("after ephemeral purge: ephemeral=%d explicit=%d, want 0 and 5", genCount, expCount)
	}
	// Now purge with explicit retention=1h and confirm aged explicit rows are removed.
	if err := cluster.PurgePoolOutcomes(ctx, a.Pool(), time.Hour, time.Hour); err != nil {
		t.Fatalf("PurgePoolOutcomes(explicit) = %v", err)
	}
	if err := a.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_commands`).Scan(&expCount); err != nil {
		t.Fatal(err)
	}
	if expCount != 0 {
		t.Fatalf("after explicit purge: remaining=%d, want 0", expCount)
	}
}

func TestClusterSnapshotPersistence(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 8}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)

	// Invalid snapshot version must be rejected.
	if _, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
		StreamId: "bad-snap", Command: "order.add", CommandId: "bad-1",
		Events:   []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("1")}.Build()},
		Snapshot: v1.StreamSnapshot_builder{StateVersion: "v1", Version: 99, Data: []byte("snap")}.Build(),
	}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("invalid snapshot version = %v, want InvalidArgument", err)
	}

	// Commit 15 events with a snapshot persisted at version 10.
	for i := range 15 {
		req := v1.CommitDecisionRequest_builder{
			StreamId: "s1", ExpectedVersion: uint64(i), Command: "order.add", CommandId: fmt.Sprintf("c-%d", i),
			Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte(fmt.Sprintf("e%d", i+1))}.Build()},
		}.Build()
		if i+1 == 10 {
			req.SetSnapshot(v1.StreamSnapshot_builder{StateVersion: "v1", Version: 10, Data: []byte("state-at-10")}.Build())
		}
		if _, err := svc.CommitDecision(ctx, req); err != nil {
			t.Fatal(err)
		}
	}

	// Cold read with matching state_version returns snapshot@10 + only 5 tail records (11..15).
	res, err := svc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamId: "s1", SnapshotStateVersion: "v1",
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if res.GetThroughVersion() != 15 || !res.HasSnapshot() || res.GetSnapshot().GetVersion() != 10 || string(res.GetSnapshot().GetData()) != "state-at-10" {
		t.Fatalf("snapshot ReadHistory = through=%d snap=%v", res.GetThroughVersion(), res.GetSnapshot())
	}
	if len(res.GetRecords()) != 5 || res.GetRecords()[0].GetVersion() != 11 || res.GetRecords()[4].GetVersion() != 15 {
		t.Fatalf("tail records = %d (%v)", len(res.GetRecords()), res.GetRecords())
	}

	// Explicit through_version before the snapshot falls back to full events 1..7.
	early, err := svc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamId: "s1", ThroughVersion: 7, SnapshotStateVersion: "v1",
	}.Build())
	if err != nil || early.HasSnapshot() || len(early.GetRecords()) != 7 || early.GetThroughVersion() != 7 {
		t.Fatalf("early ReadHistory = snap=%v len=%d through=%d err=%v", early.HasSnapshot(), len(early.GetRecords()), early.GetThroughVersion(), err)
	}

	// Mismatched state_version falls back to full events 1..15.
	miss, err := svc.ReadHistory(ctx, v1.ReadHistoryRequest_builder{
		StreamId: "s1", SnapshotStateVersion: "v2",
	}.Build())
	if err != nil || miss.HasSnapshot() || len(miss.GetRecords()) != 15 {
		t.Fatalf("mismatched state_version = snap=%v len=%d err=%v", miss.HasSnapshot(), len(miss.GetRecords()), err)
	}
}

// The owner store's outcome retention decides when a command ID is free
// again, as for an App on the store.
func TestServiceUsesStoreOutcomeRetention(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a := postgrestest.Open(t), postgrestest.Open(t, postgres.WithOutcomeRetention(50*time.Millisecond))
	cl, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "orders", StreamType: "order", Buckets: 4}, map[string]*postgres.Store{"a": a})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	reg, err := cluster.Bootstrap(ctx, dir, map[string]string{"a": "DB_A"})
	if err != nil {
		t.Fatal(err)
	}
	svc := cluster.NewService(cl, reg)
	commit := func(expected uint64) *v1.CommitDecisionResponse {
		t.Helper()
		res, err := svc.CommitDecision(ctx, v1.CommitDecisionRequest_builder{
			StreamId: "r1", ExpectedVersion: expected, Command: "order.add", CommandId: "once",
			Events: []*v1.DecidedEvent{v1.DecidedEvent_builder{EventCase: "added", Data: []byte("x")}.Build()},
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := commit(0); res.GetReplayed() || res.GetVersion() != 1 {
		t.Fatalf("first commit = %v", res)
	}
	if res := commit(0); !res.GetReplayed() || res.GetVersion() != 1 {
		t.Fatalf("commit within the retention = %v, want the replayed version 1", res)
	}
	time.Sleep(100 * time.Millisecond)
	if res := commit(1); res.GetReplayed() || res.GetVersion() != 2 {
		t.Fatalf("commit after the retention = %v, want a new version 2", res)
	}
}
