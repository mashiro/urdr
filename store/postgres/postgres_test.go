package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/store/storetest"
)

func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Harness {
		pool := postgrestest.Pool(t, 16)
		baseOpts := []postgres.Option{
			postgres.WithShards(4),
			postgres.WithPollInterval(25 * time.Millisecond),
		}
		return storetest.Harness{
			Open: func() store.Store {
				return postgres.New(pool, baseOpts...)
			},
			OpenWith: func(signal coord.Signal, leases coord.Leases) store.Store {
				opts := append([]postgres.Option{}, baseOpts...)
				if signal != nil {
					opts = append(opts, postgres.WithSignal(signal))
				}
				if leases != nil {
					opts = append(opts, postgres.WithLeases(leases))
				}
				return postgres.New(pool, opts...)
			},
			Lapse: func() {
				for _, q := range []string{
					`UPDATE urdr_schedule SET next_at = now() - interval '1 second' WHERE claim_until IS NOT NULL OR attempts > 0`,
					`UPDATE urdr_requests SET claim_until = now() - interval '1 second' WHERE claim_until IS NOT NULL`,
				} {
					if _, err := pool.Exec(t.Context(), q); err != nil {
						t.Fatal(err)
					}
				}
			},
		}
	})
}

func TestAppendLoadSnapshotDelete(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgrestest.Open(t, postgres.WithShards(8))

	ref := store.StreamRef{Type: "cart", ID: "c1"}
	recs, err := s.Append(ctx, store.Append{
		Writes: []store.Write{{
			Stream:   ref,
			Expected: 0,
			Events:   []store.NewEvent{{Case: "created", Data: []byte("e1")}},
		}},
		Metadata: store.Metadata{Command: "CreateCart", RunID: "run-1"},
	}, nil)
	if err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	if len(recs) != 1 || recs[0].Version != 1 || recs[0].Seq != 1 {
		t.Fatalf("unexpected recs: %+v", recs)
	}

	// Multi-event append on fast path.
	recs2, err := s.Append(ctx, store.Append{
		Writes: []store.Write{{
			Stream:   ref,
			Expected: 1,
			Events: []store.NewEvent{
				{Case: "item_added", Data: []byte("e2")},
				{Case: "item_added", Data: []byte("e3")},
			},
		}},
	}, nil)
	if err != nil {
		t.Fatalf("Append 2: %v", err)
	}
	if len(recs2) != 2 || recs2[0].Version != 2 || recs2[1].Version != 3 || recs2[1].Seq != 3 {
		t.Fatalf("unexpected recs2: %+v", recs2)
	}

	// Version conflict.
	_, err = s.Append(ctx, store.Append{
		Writes: []store.Write{{
			Stream:   ref,
			Expected: 1,
			Events:   []store.NewEvent{{Case: "item_added", Data: []byte("bad")}},
		}},
	}, nil)
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("want ErrVersionConflict, got %v", err)
	}

	// Snapshot + LoadFromSnapshot (1-RT).
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Expected: 3}},
		Snapshots: []store.SnapshotWrite{{Stream: ref, StateVersion: "v1", Snapshot: store.Snapshot{Version: 2, Data: []byte("snap2")}}}}, nil); err != nil {
		t.Fatalf("storing a snapshot: %v", err)
	}
	snap, ok, tail, err := s.LoadFromSnapshot(ctx, ref, "v1", 0)
	if err != nil || !ok || snap.Version != 2 || string(snap.Data) != "snap2" || len(tail) != 1 || tail[0].Version != 3 {
		t.Fatalf("LoadFromSnapshot = %+v, %v, %+v, %v", snap, ok, tail, err)
	}

	// Streams list.
	streams, err := s.Streams(ctx, store.StreamFilter{Type: "cart"})
	if err != nil || len(streams) != 1 || streams[0].Stream != ref || streams[0].Version != 3 {
		t.Fatalf("Streams = %+v, %v", streams, err)
	}

	// Delete blocked while follower is behind.
	if err := s.Delete(ctx, ref, []string{"p1"}); !errors.Is(err, store.ErrBehind) {
		t.Fatalf("Delete while behind = %v, want ErrBehind", err)
	}
	// Advance p1 past ref's shard, then Delete succeeds.
	n, err := s.AdvanceShard(ctx, "p1", recs[0].Shard, 10, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
		return nil
	})
	if err != nil || n != 3 {
		t.Fatalf("AdvanceShard = %d, %v", n, err)
	}
	if err := s.Delete(ctx, ref, []string{"p1"}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// Appending to deleted stream fails with ErrDeleted.
	_, err = s.Append(ctx, store.Append{
		Writes: []store.Write{{
			Stream:   ref,
			Expected: 0,
			Events:   []store.NewEvent{{Case: "created", Data: []byte("x")}},
		}},
	}, nil)
	if !errors.Is(err, store.ErrDeleted) {
		t.Fatalf("Append deleted = %v, want ErrDeleted", err)
	}
}

func TestTwoStreamsCommandDedupAndUniques(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgrestest.Open(t, postgres.WithShards(8))

	a := store.StreamRef{Type: "account", ID: "alice"}
	b := store.StreamRef{Type: "account", ID: "bob"}

	recs, err := s.Append(ctx, store.Append{
		Writes: []store.Write{
			{Stream: a, Expected: 0, Events: []store.NewEvent{{Case: "debited", Data: []byte("10")}}},
			{Stream: b, Expected: 0, Events: []store.NewEvent{{Case: "credited", Data: []byte("10")}}},
		},
		Uniques: []store.UniqueOp{{
			Namespace: "email",
			Stream:    a,
			Claim:     []string{"alice@example.com"},
		}},
		Outcome: &store.Outcome{
			Key: "cmd-1",
			Streams: []store.StreamVersion{
				{Stream: a, Version: 1},
				{Stream: b, Version: 1},
			},
			Command: "Transfer",
		},
	}, nil)
	if err != nil || len(recs) != 2 {
		t.Fatalf("Append 2 streams = %d, %v", len(recs), err)
	}

	// Duplicate command id rejected.
	_, err = s.Append(ctx, store.Append{
		Writes:  []store.Write{{Stream: a, Expected: 1, Events: []store.NewEvent{{Case: "x", Data: []byte("1")}}}},
		Outcome: &store.Outcome{Key: "cmd-1"},
	}, nil)
	if !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatalf("want ErrDuplicateCommand, got %v", err)
	}
	out, ok, err := s.Outcome(ctx, "cmd-1", 0)
	if err != nil || !ok || out.Token == "" || len(out.Streams) != 2 {
		t.Fatalf("Outcome = %+v, %v, %v", out, ok, err)
	}

	// Unique lookup and collision.
	owner, ok, err := s.LookupUnique(ctx, "email", "alice@example.com")
	if err != nil || !ok || owner != a {
		t.Fatalf("LookupUnique = %v, %v, %v", owner, ok, err)
	}
	_, err = s.Append(ctx, store.Append{
		Writes:  []store.Write{{Stream: b, Expected: 1, Events: []store.NewEvent{{Case: "x", Data: []byte("1")}}}},
		Uniques: []store.UniqueOp{{Namespace: "email", Stream: b, Claim: []string{"alice@example.com"}}},
	}, nil)
	if !s.IsUniqueViolation(err) {
		t.Fatalf("want unique violation, got %v", err)
	}
}

func TestViewsIndexesAndKeysetPagination(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgrestest.Open(t, postgres.WithShards(4))

	spec := store.ViewSpec{
		Name:    "cart_summaries",
		Version: 1,
		Indexes: []store.ViewIndex{{Name: "items", Kind: store.IndexInt64}},
	}
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{spec}); err != nil {
		t.Fatalf("EnsureViews: %v", err)
	}

	ref := store.StreamRef{Type: "cart", ID: "c1"}
	_, err := s.Append(ctx, store.Append{
		Writes: []store.Write{{Stream: ref, Expected: 0, Events: []store.NewEvent{{Case: "created", Data: []byte("1")}}}},
		Views: []store.ViewMutation{{
			View:    "cart_summaries",
			Version: 1,
			Indexes: spec.Indexes,
			Upserts: []store.ViewRow{
				{Key: "c1", Data: []byte("d1"), Indexes: map[string]any{"items": int64(5)}},
				{Key: "c2", Data: []byte("d2"), Indexes: map[string]any{"items": int64(12)}},
				{Key: "c3", Data: []byte("d3"), Indexes: map[string]any{"items": int64(5)}},
			},
		}},
	}, nil)
	if err != nil {
		t.Fatalf("Append with views: %v", err)
	}

	data, ok, err := s.GetView(ctx, "cart_summaries", 0, "c2")
	if err != nil || !ok || string(data) != "d2" {
		t.Fatalf("GetView = %q, %v, %v", data, ok, err)
	}

	// Query by secondary index DESC with keyset pagination (page size 2).
	p1, err := s.ListView(ctx, store.ViewQuery{
		View:      "cart_summaries",
		Index:     "items",
		IndexKind: store.IndexInt64,
		Desc:      true,
		Limit:     2,
	})
	if err != nil || len(p1) != 2 || p1[0].Key != "c2" || p1[1].Key != "c3" {
		t.Fatalf("ListView page 1 = %+v, %v", p1, err)
	}
	p2, err := s.ListView(ctx, store.ViewQuery{
		View:      "cart_summaries",
		Index:     "items",
		IndexKind: store.IndexInt64,
		Desc:      true,
		HasAfter:  true,
		AfterKey:  p1[1].Key,
		AfterVal:  p1[1].Indexes["items"],
		Limit:     2,
	})
	if err != nil || len(p2) != 1 || p2[0].Key != "c1" {
		t.Fatalf("ListView page 2 = %+v, %v", p2, err)
	}

	// Blue-green version activation.
	spec2 := store.ViewSpec{Name: "cart_summaries", Version: 2, Indexes: spec.Indexes}
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{spec2}); err != nil {
		t.Fatalf("EnsureViews v2: %v", err)
	}
	v, ok, err := s.ActiveViewVersion(ctx, "cart_summaries")
	if err != nil || !ok || v != 1 {
		t.Fatalf("ActiveViewVersion = %d, %v, %v", v, ok, err)
	}
	if err := s.ActivateView(ctx, "cart_summaries", 2); err != nil {
		t.Fatalf("ActivateView: %v", err)
	}
	v, ok, err = s.ActiveViewVersion(ctx, "cart_summaries")
	if err != nil || !ok || v != 2 {
		t.Fatalf("ActiveViewVersion after flip = %d, %v, %v", v, ok, err)
	}
}

func TestConcurrentShardedAppendsAndFollowers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgrestest.Open(t, postgres.WithShards(16))

	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ref := store.StreamRef{Type: "item", ID: string(rune('a' + id))}
			for i := range perWorker {
				_, err := s.Append(ctx, store.Append{
					Writes: []store.Write{{
						Stream:   ref,
						Expected: uint64(i),
						Events:   []store.NewEvent{{Case: "inc", Data: []byte("1")}},
					}},
				}, nil)
				if err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent append: %v", err)
	}

	// Verify gap-free total across shards and ReadAfter cursor pagination.
	prog, err := s.Progress(ctx, "proj")
	if err != nil || prog.Behind != workers*perWorker {
		t.Fatalf("Progress = %+v, %v; want Behind=%d", prog, err, workers*perWorker)
	}
	var cursor store.Cursor
	seen := 0
	for {
		recs, next, err := s.ReadAfter(ctx, cursor, nil, 15)
		if err != nil {
			t.Fatalf("ReadAfter: %v", err)
		}
		if len(recs) == 0 {
			break
		}
		seen += len(recs)
		cursor = next
	}
	if seen != workers*perWorker {
		t.Fatalf("ReadAfter saw %d events, want %d", seen, workers*perWorker)
	}

	// Lease acquisition and release.
	l1, ok, err := s.AcquireLease(ctx, "test-lease")
	if err != nil || !ok {
		t.Fatalf("AcquireLease: %v, %v", ok, err)
	}
	if err := l1.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Notices listen delivers local commit immediately.
	lctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	gotEvents := make(chan struct{}, 1)
	listening := make(chan struct{}, 1)
	go func() {
		_ = s.Listen(lctx, func(n coord.Notice) {
			if n == coord.NoticeListening {
				select {
				case listening <- struct{}{}:
				default:
				}
			}
			if n == coord.NoticeEvents {
				select {
				case gotEvents <- struct{}{}:
				default:
				}
			}
		})
	}()
	<-listening
	_, err = s.Append(ctx, store.Append{
		Writes: []store.Write{{
			Stream:   store.StreamRef{Type: "item", ID: "notify"},
			Expected: 0,
			Events:   []store.NewEvent{{Case: "inc", Data: []byte("1")}},
		}},
	}, nil)
	if err != nil {
		t.Fatalf("Append for notice: %v", err)
	}
	select {
	case <-gotEvents:
	case <-lctx.Done():
		t.Fatal("did not receive NoticeEvents")
	}
}

func TestWorkerMembershipExpiresAndMigratesExistingSchema(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t, 8)
	s := postgres.New(pool)
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	// Model the previous metadata version without relying on a second schema copy.
	if _, err := pool.Exec(t.Context(), `DROP TABLE urdr_workers; UPDATE urdr_meta SET value='1' WHERE key='schema_version'`); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HeartbeatWorker(t.Context(), "v", store.Worker{ID: "expired"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `UPDATE urdr_workers SET expires_at=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	got, err := s.HeartbeatWorker(t.Context(), "v", store.Worker{ID: "live"}, time.Minute)
	if err != nil || len(got) != 1 || got[0].ID != "live" {
		t.Fatalf("members=%v,%v", got, err)
	}
	var count int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM urdr_workers`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expired rows retained: %d", count)
	}
}

func TestReadAfterDoesNotSkipWhenTimestampsReverseWithinShard(t *testing.T) {
	t.Parallel()
	pool := postgrestest.Pool(t, 8)
	s := postgres.New(pool, postgres.WithShards(1))
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		_, err := s.Append(t.Context(), store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "test", ID: id}, Events: []store.NewEvent{{Case: "added", Data: []byte("{}")}}}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Concurrent callers capture wall times before serialization; a later seq
	// can therefore carry an earlier timestamp, even on one database node.
	if _, err := pool.Exec(t.Context(), `UPDATE urdr_events SET recorded_at=now()-interval '1 hour', stored_at=now()-interval '1 hour' WHERE seq=2`); err != nil {
		t.Fatal(err)
	}
	records, _, err := s.ReadAfter(t.Context(), nil, nil, 2)
	if err != nil || len(records) != 2 || records[0].Seq != 1 || records[1].Seq != 2 {
		t.Fatalf("page = %v,%v; want sequences 1,2", records, err)
	}
}

// Fresh concurrent deployments must serialize DDL, not race pg_catalog inserts.
func TestConcurrentFreshMigration(t *testing.T) {
	pool := postgrestest.Pool(t, 16)
	start := make(chan struct{})
	results := make(chan error, 8)
	for range 8 {
		go func() {
			<-start
			results <- postgres.New(pool).Migrate(t.Context(), nil)
		}()
	}
	close(start)
	for range 8 {
		if err := <-results; err != nil {
			t.Errorf("concurrent migration: %v", err)
		}
	}
}

func TestRoutingAssignmentsSurviveConcurrentCandidatesAndReopen(t *testing.T) {
	s := postgrestest.Open(t)
	results := make(chan string, 16)
	for i := range 16 {
		go func() {
			candidate := "a"
			if i%2 == 1 {
				candidate = "b"
			}
			owner, err := s.ResolveRoute(t.Context(), "orders", "customer", candidate)
			if err != nil {
				t.Error(err)
			}
			results <- owner
		}()
	}
	first := <-results
	for range 15 {
		if got := <-results; got != first {
			t.Errorf("owners disagree: %q vs %q", first, got)
		}
	}
	reopened := postgres.New(postgres.Pool(s))
	got, err := reopened.ResolveRoute(t.Context(), "orders", "customer", "new-cell")
	if err != nil || got != first {
		t.Fatalf("reopen changed owner: %q %v", got, err)
	}
	other, err := s.ResolveRoute(t.Context(), "payments", "customer", "payment-cell")
	if err != nil || other != "payment-cell" {
		t.Fatalf("domains share assignment: %q %v", other, err)
	}
}
