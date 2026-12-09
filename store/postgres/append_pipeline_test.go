package postgres_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

type appendCalls struct{ calls atomic.Int64 }

func (c *appendCalls) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.calls.Add(1)
	return ctx
}
func (*appendCalls) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (c *appendCalls) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.calls.Add(1)
	return ctx
}
func (*appendCalls) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*appendCalls) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

func TestAppendWithViewsBoundsDatabaseCallsAndRollsBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := postgrestest.Pool(t)
	cfg := base.Config()
	calls := &appendCalls{}
	cfg.ConnConfig.Tracer = calls
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureView(ctx, store.ViewSpec{Name: "summary", Version: 1}); err != nil {
		t.Fatal(err)
	}
	a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "1"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}, Views: []store.ViewMutation{{View: "summary", Version: 1, Upserts: []store.ViewRow{{Key: "1", Data: []byte("first")}}}}}
	calls.calls.Store(0)
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := calls.calls.Load(); got > 1 {
		t.Errorf("append with a view used %d database calls, want at most 1 batch including BEGIN and COMMIT", got)
	}
	first := records[0]
	a.Views[0].Upserts[0].Data = []byte("stale")
	if _, err := s.Append(ctx, a, nil); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("stale append: %v", err)
	}
	data, ok, err := s.GetView(ctx, "summary", 1, "1")
	if err != nil || !ok || string(data) != "first" {
		t.Fatalf("view after conflict = %q, %v, %v", data, ok, err)
	}
	a.Writes[0].Expected = 1
	a.Views[0].View = "missing"
	if _, err := s.Append(ctx, a, nil); err == nil {
		t.Fatal("missing view must abort append")
	}
	a.Views[0].View = "summary"
	a.Writes[0].Events = append(a.Writes[0].Events, store.NewEvent{Case: "added", Data: []byte("second")})
	a.Views[0].Upserts[0].Data = []byte("latest")
	records, err = s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].Seq != first.Seq+1 || records[1].Version != 3 {
		t.Fatalf("records after rollback: %+v", records)
	}
	data, ok, err = s.GetView(ctx, "summary", 1, "1")
	if err != nil || !ok || string(data) != "latest" {
		t.Fatalf("view after append = %q, %v, %v", data, ok, err)
	}
	a.Writes[0].Expected = 3
	a.Writes[0].Events = a.Writes[0].Events[:1]
	a.Outcome = &store.Outcome{Key: "deduplicated", Streams: []store.StreamVersion{{Stream: a.Writes[0].Stream, Version: 4}}}
	calls.calls.Store(0)
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	if got := calls.calls.Load(); got > 7 {
		t.Errorf("deduplicated append used %d database calls, want at most 7", got)
	}
	if _, err := s.Append(ctx, a, nil); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatalf("repeated command: %v", err)
	}

}

func TestAdvanceShardBoundsDatabaseCallsAndRollsBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	calls := &appendCalls{}
	cfg.ConnConfig.Tracer = calls
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	recs, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "1"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	fail := errors.New("apply failed")
	if n, err := s.AdvanceShard(ctx, "totals", recs[0].Shard, 10, false, func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error { return fail }); n != 0 || !errors.Is(err, fail) {
		t.Fatalf("failed advance = %d, %v", n, err)
	}
	calls.calls.Store(0)
	n, err := s.AdvanceShard(ctx, "totals", recs[0].Shard, 10, false, func(_ context.Context, _ store.Tx, got []store.Record, _ *store.ProjectionVersion) error {
		if len(got) != 1 || got[0].Seq != recs[0].Seq {
			t.Fatalf("records after rollback = %+v", got)
		}
		return nil
	})
	if err != nil || n != 1 {
		t.Fatalf("advance = %d, %v", n, err)
	}
	if got := calls.calls.Load(); got > 4 {
		t.Errorf("advance used %d database calls, want at most 4 excluding application writes", got)
	}
	n, err = s.AdvanceShard(ctx, "totals", recs[0].Shard, 10, false, func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error {
		t.Fatal("already applied")
		return nil
	})
	if err != nil || n != 0 {
		t.Fatalf("empty advance = %d, %v", n, err)
	}
	// A mixed batch must use each shard's own checkpoint: the first is caught
	// up, while the second has no checkpoint yet.
	more, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "2"}, Events: []store.NewEvent{{Case: "added", Data: []byte("second")}}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if more[0].Shard == recs[0].Shard {
		t.Fatal("test streams must use different shards")
	}
	shards := []int16{more[0].Shard, recs[0].Shard}
	calls.calls.Store(0)
	n, err = s.AdvanceShards(ctx, "totals", shards, 10, false, func(_ context.Context, _ store.Tx, got []store.Record, _ *store.ProjectionVersion) error {
		if len(got) != 1 || got[0].Key() != more[0].Key() {
			t.Fatalf("mixed checkpoints replayed or skipped records: %+v", got)
		}
		return nil
	})
	if err != nil || n != 1 {
		t.Fatalf("batch advance=%d,%v", n, err)
	}
	if got := calls.calls.Load(); got > 4 {
		t.Errorf("batch advance used %d database calls, want at most 4 excluding application writes", got)
	}
	n, err = s.AdvanceShards(ctx, "totals", shards, 10, false, func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error {
		t.Fatal("batch replayed committed events")
		return nil
	})
	if err != nil || n != 0 {
		t.Fatalf("empty batch advance=%d,%v", n, err)
	}
}

func TestAppendViewMutationsRemainAtomicAndOrdered(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	indexes := []store.ViewIndex{{Name: "name", Kind: store.IndexString}, {Name: "count", Kind: store.IndexInt64}, {Name: "active", Kind: store.IndexBool}, {Name: "at", Kind: store.IndexTime}}
	for _, name := range []string{"a", "b"} {
		if err := s.EnsureView(ctx, store.ViewSpec{Name: name, Version: 1, Indexes: indexes}); err != nil {
			t.Fatal(err)
		}
	}
	row := func(value string) store.ViewRow {
		return store.ViewRow{Key: "key", Data: []byte(value), Indexes: map[string]any{"name": value, "count": int64(42), "active": true}}
	}
	a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "1"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}, Views: []store.ViewMutation{
		{View: "a", Version: 1, Indexes: indexes, Upserts: []store.ViewRow{row("first")}},
		{View: "b", Version: 1, Indexes: indexes, Upserts: []store.ViewRow{row("other")}},
	}}
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	a.Views = []store.ViewMutation{{View: "a", Version: 1, Deletes: []string{"key"}}}
	if _, err := s.Append(ctx, a, nil); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("stale delete = %v", err)
	}
	if data, ok, err := s.GetView(ctx, "a", 1, "key"); err != nil || !ok || string(data) != "first" {
		t.Fatalf("conflicted delete = %q, %v, %v", data, ok, err)
	}
	a.Writes[0].Expected = 1
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.GetView(ctx, "a", 1, "key"); err != nil || ok {
		t.Fatalf("delete = %v, %v", ok, err)
	}
	a.Writes[0].Expected = 2
	a.Views = []store.ViewMutation{
		{View: "a", Version: 1, Indexes: indexes, Upserts: []store.ViewRow{row("intermediate")}},
		{View: "a", Version: 1, Indexes: indexes, Upserts: []store.ViewRow{row("last")}},
	}
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	if data, ok, err := s.GetView(ctx, "a", 1, "key"); err != nil || !ok || string(data) != "last" {
		t.Fatalf("ordered mutations = %q, %v, %v", data, ok, err)
	}
	rows, err := s.ListView(ctx, store.ViewQuery{View: "a", Version: 1, Index: "count", MinOp: store.OpEq, MinVal: int64(42)})
	if err != nil || len(rows) != 1 {
		t.Fatalf("indexed rows = %+v, %v", rows, err)
	}
	if err := s.Delete(ctx, a.Writes[0].Stream, nil); err != nil {
		t.Fatal(err)
	}
	a.Writes[0].Expected = 3
	a.Views = []store.ViewMutation{{View: "b", Version: 1, Deletes: []string{"key"}}}
	if _, err := s.Append(ctx, a, nil); !errors.Is(err, store.ErrDeleted) {
		t.Fatalf("deleted stream = %v", err)
	}
	if data, ok, err := s.GetView(ctx, "b", 1, "key"); err != nil || !ok || string(data) != "other" {
		t.Fatalf("view after deleted stream append = %q, %v, %v", data, ok, err)
	}
}
