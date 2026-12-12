package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

type appendCalls struct {
	calls      atomic.Int64
	statements atomic.Int64
	// prepares counts the round trips that prepare a statement its
	// connection has not sent before.
	prepares atomic.Int64
}

func (c *appendCalls) TracePrepareStart(ctx context.Context, _ *pgx.Conn, _ pgx.TracePrepareStartData) context.Context {
	return ctx
}
func (c *appendCalls) TracePrepareEnd(_ context.Context, _ *pgx.Conn, data pgx.TracePrepareEndData) {
	if !data.AlreadyPrepared {
		c.prepares.Add(1)
	}
}

func (c *appendCalls) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.calls.Add(1)
	c.statements.Add(1)
	return ctx
}
func (*appendCalls) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (c *appendCalls) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	c.calls.Add(1)
	return ctx
}
func (c *appendCalls) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {
	c.statements.Add(1)
}
func (*appendCalls) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func TestAppendWithViewsBoundsDatabaseCallsAndRollsBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: "summary", Version: 1}}); err != nil {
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
	calls.calls.Store(0)
	if _, err := s.Append(ctx, a, nil); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("stale append: %v", err)
	}
	// The batch has no BEGIN: PostgreSQL rolls back what a statement of it
	// fails, and no ROLLBACK follows.
	if got := calls.calls.Load(); got != 1 {
		t.Errorf("a refused append used %d database calls, want its 1 batch", got)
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
	if got := calls.calls.Load(); got > 3 {
		t.Errorf("deduplicated append used %d database calls, want at most 3", got)
	}
	if _, err := s.Append(ctx, a, nil); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatalf("repeated command: %v", err)
	}

}

func TestAdvanceShardBoundsDatabaseCallsAndRollsBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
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
	calls.statements.Store(0)
	n, _, err = s.AdvanceShards(ctx, "totals", shards, 10, false, func(_ context.Context, _ store.Tx, got []store.Record, _ *store.ProjectionVersion) error {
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
	// The four of the round and the transaction's setting, sent with BEGIN.
	if got := calls.statements.Load(); got > 5 {
		t.Errorf("batch advance used %d SQL statements, want at most 5 excluding application writes", got)
	}
	n, _, err = s.AdvanceShards(ctx, "totals", shards, 10, false, func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error {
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
		if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: name, Version: 1, Indexes: indexes}}); err != nil {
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

func TestAppendBatchReusesConnectionAfterRollback(t *testing.T) {
	for _, retryable := range []bool{true, false} {
		t.Run(fmt.Sprintf("retryable=%v", retryable), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cfg := postgrestest.Pool(t).Config()
			cfg.MaxConns = 1
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			s := postgres.New(pool)
			if err := s.Migrate(ctx, nil); err != nil {
				t.Fatal(err)
			}
			code := "23514"
			if retryable {
				code = "40001"
			}
			_, err = pool.Exec(ctx, fmt.Sprintf(`CREATE SEQUENCE fail_once;
    CREATE FUNCTION reject_first() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
     IF nextval('fail_once')=1 THEN RAISE EXCEPTION 'injected append failure' USING ERRCODE='%s'; END IF;
     RETURN NEW;
    END $$;
    CREATE TRIGGER reject_first BEFORE INSERT ON urdr_events FOR EACH ROW EXECUTE FUNCTION reject_first()`, code))
			if err != nil {
				t.Fatal(err)
			}
			var before, after uint32
			if err := pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&before); err != nil {
				t.Fatal(err)
			}
			a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "retry"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}}
			records, err := s.Append(ctx, a, nil)
			if retryable && err != nil {
				t.Fatal(err)
			}
			if !retryable {
				if err == nil {
					t.Fatal("non-retryable error was swallowed")
				}
				records, err = s.Append(ctx, a, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			if len(records) != 1 || records[0].Seq != 1 || records[0].Version != 1 {
				t.Fatalf("rollback leaked writes: %+v", records)
			}
			if err := pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&after); err != nil {
				t.Fatal(err)
			}
			if after != before {
				t.Errorf("failed append discarded healthy connection: PID %d -> %d", before, after)
			}
		})
	}
}

func TestAppendDoesNotPredicateLockOtherShards(t *testing.T) {
	for _, events := range []int{1, 2} {
		for _, callback := range []bool{false, true} {
			t.Run(fmt.Sprintf("events=%d/callback=%v", events, callback), func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				cfg := postgrestest.Pool(t).Config()
				// Tiny analyzed counter tables favor sequential scans. Force that plan
				// preference so the regression does not depend on server cost settings.
				cfg.ConnConfig.RuntimeParams["enable_indexscan"] = "off"
				cfg.ConnConfig.RuntimeParams["enable_bitmapscan"] = "off"
				pool, err := pgxpool.NewWithConfig(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				s := postgres.New(pool)
				if err := s.Migrate(ctx, nil); err != nil {
					t.Fatal(err)
				}
				_, err = pool.Exec(ctx, `ANALYZE urdr_shards;
     CREATE FUNCTION check_shard_predicate() RETURNS trigger LANGUAGE plpgsql AS $$
     BEGIN
      IF EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND mode='SIReadLock'
       AND locktype='relation' AND relation='urdr_shards'::regclass) THEN
       RAISE EXCEPTION 'append acquired a predicate lock covering other shards';
      END IF;
      RETURN NEW;
     END $$;
     CREATE TRIGGER check_shard_predicate BEFORE INSERT ON urdr_events
      FOR EACH ROW EXECUTE FUNCTION check_shard_predicate()`)
				if err != nil {
					t.Fatal(err)
				}
				a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "counter"}}}}
				for range events {
					a.Writes[0].Events = append(a.Writes[0].Events, store.NewEvent{Case: "added", Data: []byte("event")})
				}
				var apply func(context.Context, store.Tx, []store.Record) error
				if callback {
					apply = func(context.Context, store.Tx, []store.Record) error { return nil }
				}
				for batch := range 2 {
					a.Writes[0].Expected = uint64(batch * events)
					records, err := s.Append(ctx, a, apply)
					if err != nil {
						t.Fatal(err)
					}
					if len(records) != events || records[len(records)-1].Seq != uint64((batch+1)*events) {
						t.Fatalf("counter gap: %+v", records)
					}
				}
			})
		}
	}
}

func TestCommandClaimDoesNotPredicateLockOtherKeys(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	cfg.ConnConfig.RuntimeParams["enable_indexscan"] = "off"
	cfg.ConnConfig.RuntimeParams["enable_bitmapscan"] = "off"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `CREATE FUNCTION check_command_predicate() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND mode='SIReadLock'
 AND relation='urdr_commands'::regclass) THEN
 RAISE EXCEPTION 'command claim predicate locks unrelated keys';
 END IF;
 RETURN NEW;
 END $$;
 CREATE TRIGGER check_command_predicate BEFORE INSERT ON urdr_commands
 FOR EACH ROW EXECUTE FUNCTION check_command_predicate()`)
	if err != nil {
		t.Fatal(err)
	}
	a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "claimed"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}, Outcome: &store.Outcome{Key: "append"}}
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Reject(ctx, store.Outcome{Key: "reject", Rejection: []byte("rejected")}, nil, 0); err != nil {
		t.Fatal(err)
	}
}

func TestCommandClaimRollsBackWithInlineFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "rollback"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}, Outcome: &store.Outcome{Key: "claim", Command: "add"}}
	failed := errors.New("inline failure")
	_, err := s.Append(ctx, a, func(context.Context, store.Tx, []store.Record) error {
		// Another connection must never observe the incomplete reservation.
		if _, found, err := s.Outcome(ctx, "claim", 0); err != nil || found {
			t.Errorf("uncommitted outcome visible: found=%v err=%v", found, err)
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("Append = %v, want inline failure", err)
	}
	if _, found, err := s.Outcome(ctx, "claim", 0); err != nil || found {
		t.Fatalf("rolled-back outcome visible: found=%v err=%v", found, err)
	}
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Seq != 1 || records[0].Version != 1 {
		t.Fatalf("rollback leaked writes: %+v", records)
	}
	outcome, found, err := s.Outcome(ctx, "claim", 0)
	if err != nil || !found || outcome.Command != "add" || outcome.Token == "" {
		t.Fatalf("completed outcome = %+v, found=%v err=%v", outcome, found, err)
	}
}

func TestProjectionDoesNotPredicateLockOtherCheckpoints(t *testing.T) {
	for _, multi := range []bool{false, true} {
		t.Run(fmt.Sprint(multi), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cfg := postgrestest.Pool(t).Config()
			cfg.ConnConfig.RuntimeParams["enable_indexscan"] = "off"
			cfg.ConnConfig.RuntimeParams["enable_bitmapscan"] = "off"
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			s := postgres.New(pool)
			if err := s.Migrate(ctx, nil); err != nil {
				t.Fatal(err)
			}
			first := store.StreamRef{Type: "cart", ID: "first"}
			second := store.StreamRef{Type: "cart", ID: "second"}
			for store.Shard(first, s.Shards()) == store.Shard(second, s.Shards()) {
				second.ID += "x"
			}
			var shards []int16
			for _, ref := range []store.StreamRef{first, second} {
				records, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}}, nil)
				if err != nil {
					t.Fatal(err)
				}
				shards = append(shards, records[0].Shard)
			}
			apply := func(ctx context.Context, tx store.Tx, _ []store.Record, _ *store.ProjectionVersion) error {
				var wide bool
				err := postgres.Tx(tx).QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND mode='SIReadLock' AND locktype='relation' AND relation='urdr_followers'::regclass)`).Scan(&wide)
				if wide {
					t.Error("projection predicate locks unrelated checkpoints")
				}
				return err
			}
			var n int
			if multi {
				n, _, err = s.AdvanceShards(ctx, "totals", shards, 10, false, apply)
			} else {
				n, err = s.AdvanceShard(ctx, "totals", shards[0], 10, false, apply)
			}
			want := 1
			if multi {
				want = 2
			}
			if err != nil || n != want {
				t.Fatalf("advance=%d,%v want %d", n, err, want)
			}
		})
	}
}

func TestAdvanceShardRejectsUnknownShardWithoutCreatingCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	for _, sh := range []int16{-1, int16(s.Shards())} {
		_, err := s.AdvanceShard(ctx, "unknown", sh, 1, false, func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error {
			t.Error("callback on unknown shard")
			return nil
		})
		if !errors.Is(err, store.ErrUnknownPosition) {
			t.Fatalf("invalid shard %d: %v", sh, err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM urdr_followers WHERE name='unknown'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("invalid checkpoint count=%d err=%v", count, err)
	}
}

// An existing checkpoint keeps its row version until the projection advances it.
func TestProjectionClaimsWithoutUpdating(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := postgrestest.Open(t)
	if err := s.Seed(ctx, map[string]bool{"one": false, "many": false}); err != nil {
		t.Fatal(err)
	}
	records, err := s.Append(ctx, keyedAppend("cart", 0, "create", "created"), nil)
	if err != nil {
		t.Fatal(err)
	}
	shard := records[0].Shard
	apply := func(ctx context.Context, tx store.Tx, _ []store.Record, _ *store.ProjectionVersion) error {
		var updates int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM urdr_followers
			WHERE xmin = pg_current_xact_id()::xid`).Scan(&updates); err != nil {
			return err
		}
		if updates != 0 {
			t.Errorf("claim rewrote %d checkpoints before apply", updates)
		}
		return nil
	}
	if n, err := s.AdvanceShard(ctx, "one", shard, 10, false, apply); err != nil || n != 1 {
		t.Fatalf("advance = %d, %v", n, err)
	}
	if n, _, err := s.AdvanceShards(ctx, "many", []int16{shard, shard ^ 1}, 10, false, apply); err != nil || n != 1 {
		t.Fatalf("multi-shard advance = %d, %v", n, err)
	}
}

func TestEmptyProjectionDoesNotRewriteCheckpoints(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO urdr_followers (name,shard,seq) VALUES ('empty',0,0)`); err != nil {
		t.Fatal(err)
	}
	var before, after string
	if err := pool.QueryRow(ctx, `SELECT xmin::text FROM urdr_followers WHERE name='empty' AND shard=0`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	apply := func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error {
		t.Error("empty projection invoked apply")
		return nil
	}
	if n, err := s.AdvanceShard(ctx, "empty", 0, 10, false, apply); err != nil || n != 0 {
		t.Fatalf("empty advance=%d,%v", n, err)
	}
	if n, more, err := s.AdvanceShards(ctx, "empty", []int16{0, 1}, 10, false, apply); err != nil || n != 0 || more {
		t.Fatalf("empty multi advance=%d,%v", n, err)
	}
	if err := pool.QueryRow(ctx, `SELECT xmin::text FROM urdr_followers WHERE name='empty' AND shard=0`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Errorf("empty advance rewrote checkpoint: xmin %s -> %s", before, after)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM urdr_followers WHERE name='empty'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("empty advance created checkpoints: %d,%v", count, err)
	}
}

func TestKeyedNewStreamDoesNotPredicateLockOtherStreams(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	cfg.ConnConfig.RuntimeParams["enable_indexscan"] = "off"
	cfg.ConnConfig.RuntimeParams["enable_bitmapscan"] = "off"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `CREATE FUNCTION check_stream_predicate() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND mode='SIReadLock' AND relation='urdr_streams'::regclass) THEN
 RAISE EXCEPTION 'new stream predicate locks unrelated streams';
 END IF; RETURN NEW; END $$;
 CREATE TRIGGER check_stream_predicate BEFORE INSERT ON urdr_events FOR EACH ROW EXECUTE FUNCTION check_stream_predicate()`)
	if err != nil {
		t.Fatal(err)
	}
	a := store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "cart", ID: "new"}, Events: []store.NewEvent{{Case: "created", Data: []byte("event")}}}}, Outcome: &store.Outcome{Key: "new"}}
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
}

// tracedPool opens a pool on the test database with the supplied tracer.
// The caller closes it after the work being traced finishes.
func tracedPool(t *testing.T, tracer pgx.QueryTracer) *pgxpool.Pool {
	t.Helper()
	cfg := postgrestest.Pool(t).Config()
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

// tracedStore opens a migrated store whose database calls are counted.
func tracedStore(t *testing.T) (*postgres.Store, *appendCalls) {
	t.Helper()
	ctx := t.Context()
	calls := &appendCalls{}
	pool := tracedPool(t, calls)
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	return s, calls
}

func keyedAppend(id string, expected uint64, key string, cases ...string) store.Append {
	ref := store.StreamRef{Type: "cart", ID: id}
	w := store.Write{Stream: ref, Expected: expected}
	for _, c := range cases {
		w.Events = append(w.Events, store.NewEvent{Case: c, Data: []byte(c)})
	}
	return store.Append{Writes: []store.Write{w}, Outcome: &store.Outcome{Key: key, Command: "x.v1.Do",
		Streams: []store.StreamVersion{{Stream: ref, Version: expected + uint64(len(cases))}}}}
}

// A command with a command id sends its key claim, validation, sequence,
// events, unique claims, views and outcome together. BEGIN and COMMIT travel
// with them; with an inline callback BEGIN travels with them and COMMIT
// follows the callback.
func TestKeyedAppendBoundsDatabaseCalls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: "summary", Version: 1}}); err != nil {
		t.Fatal(err)
	}
	noSQL := func(context.Context, store.Tx, []store.Record) error { return nil }
	steps := []struct {
		name   string
		a      store.Append
		inline func(context.Context, store.Tx, []store.Record) error
		events int
	}{
		{"new stream", keyedAppend("1", 0, "k1", "added", "added"), nil, 2},
		{"existing stream", keyedAppend("1", 2, "k2", "added"), nil, 1},
		{"inline callback", keyedAppend("1", 3, "k3", "added"), noSQL, 1},
		{"new stream with an inline callback", keyedAppend("2", 0, "k4", "added"), noSQL, 1},
		{"no events", keyedAppend("1", 4, "k5"), nil, 0},
		{"no events with an inline callback", keyedAppend("1", 4, "k6"), noSQL, 0},
	}
	withView := keyedAppend("1", 4, "k7", "added")
	withView.Views = []store.ViewMutation{{View: "summary", Version: 1, Upserts: []store.ViewRow{{Key: "1", Data: []byte("v")}}}}
	withView.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: withView.Writes[0].Stream, Claim: []string{"a"}}}
	steps = append(steps, struct {
		name   string
		a      store.Append
		inline func(context.Context, store.Tx, []store.Record) error
		events int
	}{"views and unique claims", withView, nil, 1})
	for _, step := range steps {
		calls.calls.Store(0)
		records, err := s.Append(ctx, step.a, step.inline)
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		limit := int64(1)
		if step.inline != nil {
			limit = 2
		}
		if got := calls.calls.Load(); got > limit {
			t.Errorf("%s: %d database calls, want at most %d", step.name, got, limit)
		}
		if len(records) != step.events {
			t.Fatalf("%s: %d records, want %d", step.name, len(records), step.events)
		}
		w := step.a.Writes[0]
		keys := make([]store.EventKey, len(records))
		for i, r := range records {
			if r.Version != w.Expected+uint64(i)+1 || r.Case != w.Events[i].Case || r.RecordedAt.IsZero() ||
				(i > 0 && r.Seq != records[i-1].Seq+1) {
				t.Errorf("%s: record %d = %+v", step.name, i, r)
			}
			keys[i] = r.Key()
		}
		o, ok, err := s.Outcome(ctx, step.a.Outcome.Key, 0)
		if err != nil || !ok {
			t.Fatalf("%s: outcome = %v, %v", step.name, ok, err)
		}
		if want := store.FormatToken(keys...); o.Token != want || o.Command != "x.v1.Do" || o.Streams[0] != step.a.Outcome.Streams[0] {
			t.Errorf("%s: outcome = %+v, want token %q", step.name, o, want)
		}
		var stored int
		for rec, err := range s.Load(ctx, w.Stream, store.Range{}) {
			if err != nil {
				t.Fatal(err)
			}
			stored = int(rec.Version)
		}
		if want := int(w.Expected) + step.events; stored != want {
			t.Errorf("%s: stream is at version %d, want %d", step.name, stored, want)
		}
	}
	if data, ok, err := s.GetView(ctx, "summary", 1, "1"); err != nil || !ok || string(data) != "v" {
		t.Errorf("view = %q, %v, %v", data, ok, err)
	}
	if ref, ok, err := s.LookupUnique(ctx, "sku", "a"); err != nil || !ok || ref.ID != "1" {
		t.Errorf("unique owner = %v, %v, %v", ref, ok, err)
	}
}

// Statements sent with a refused claim or a stale version must not decide the
// error: a unique violation among them would be recorded as a rejection.
func TestKeyedAppendReportsItsOwnRefusal(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	taken := keyedAppend("1", 0, "k1", "added")
	taken.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: taken.Writes[0].Stream, Claim: []string{"a"}}}
	if _, err := s.Append(ctx, taken, nil); err != nil {
		t.Fatal(err)
	}
	claims := func(a store.Append) store.Append {
		a.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: a.Writes[0].Stream, Claim: []string{"a"}}}
		return a
	}
	if err := s.Delete(ctx, store.StreamRef{Type: "cart", ID: "gone"}, nil); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		a    store.Append
		want error
	}{
		{"recorded key", claims(keyedAppend("2", 0, "k1", "added")), store.ErrDuplicateCommand},
		{"recorded key on its stream", keyedAppend("1", 1, "k1", "added"), store.ErrDuplicateCommand},
		{"stale version", claims(keyedAppend("2", 3, "k2", "added")), store.ErrVersionConflict},
		{"existing stream claimed as new", claims(keyedAppend("1", 0, "k3", "added")), store.ErrVersionConflict},
		{"stale version without events", keyedAppend("1", 5, "k4"), store.ErrVersionConflict},
		{"deleted stream", claims(keyedAppend("gone", 0, "k5", "added")), store.ErrDeleted},
	} {
		_, err := s.Append(ctx, c.a, nil)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
		if s.IsUniqueViolation(err) {
			t.Errorf("%s: reported as a unique violation", c.name)
		}
		if c.a.Outcome.Key != "k1" {
			if _, ok, err := s.Outcome(ctx, c.a.Outcome.Key, 0); err != nil || ok {
				t.Errorf("%s: outcome recorded = %v, %v", c.name, ok, err)
			}
		}
	}
	o, ok, err := s.Outcome(ctx, "k1", 0)
	if err != nil || !ok || o.Streams[0].Stream.ID != "1" || o.Streams[0].Version != 1 {
		t.Errorf("first outcome = %+v, %v, %v", o, ok, err)
	}
	var n int
	for _, err := range s.Load(ctx, store.StreamRef{Type: "cart", ID: "1"}, store.Range{}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != 1 {
		t.Errorf("stream 1 has %d events, want 1", n)
	}
	other := claims(keyedAppend("2", 0, "k6", "added"))
	if _, err := s.Append(ctx, other, nil); !s.IsUniqueViolation(err) {
		t.Errorf("claim of a taken value = %v, want a unique violation", err)
	}
}

// A stale command is refused from what it read. It must not queue behind the
// writers of its shard, its view rows or the unique values it would claim for
// locks it would only roll back.
func TestStaleAppendWaitsForNoLock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: "summary", Version: 1, Indexes: []store.ViewIndex{{Name: "count", Kind: store.IndexInt64}}}}); err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "cart", ID: "1"}
	withWrites := func(a store.Append) store.Append {
		a.Views = []store.ViewMutation{{View: "summary", Version: 1, Indexes: []store.ViewIndex{{Name: "count", Kind: store.IndexInt64}},
			Deletes: []string{"old"},
			Upserts: []store.ViewRow{{Key: "1", Data: []byte("v"), Indexes: map[string]any{"count": int64(1)}}, {Key: "2", Data: []byte("w")}}}}
		a.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: ref, Claim: []string{"a"}, Release: []string{"b"}}}
		return a
	}
	if _, err := s.Append(ctx, withWrites(keyedAppend("1", 0, "k1", "added")), nil); err != nil {
		t.Fatal(err)
	}
	if data, ok, err := s.GetView(ctx, "summary", 1, "2"); err != nil || !ok || string(data) != "w" {
		t.Fatalf("view row = %q, %v, %v", data, ok, err)
	}
	rows, err := s.ListView(ctx, store.ViewQuery{View: "summary", Version: 1, Index: "count", Limit: 10})
	if err != nil || len(rows) != 2 || rows[0].Key != "2" || rows[1].Key != "1" {
		t.Fatalf("view rows by index = %+v, %v", rows, err)
	}
	writer, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(context.Background()) }()
	for _, lock := range []string{
		`UPDATE urdr_shards SET seq = seq`,
		`UPDATE urdr_view_summary_v1 SET data = data`,
		`UPDATE urdr_unique SET value = value`,
		`INSERT INTO urdr_unique (namespace, value, stream_type, stream_id) VALUES ('sku', 'c', 'cart', 'other')`,
	} {
		if _, err := writer.Exec(ctx, lock); err != nil {
			t.Fatal(err)
		}
	}
	claimsMore := func(a store.Append) store.Append {
		a = withWrites(a)
		a.Uniques[0].Claim = []string{"a", "c"}
		a.Uniques[0].ReleaseAll = true
		return a
	}
	noSQL := func(context.Context, store.Tx, []store.Record) error { return nil }
	for _, c := range []struct {
		name   string
		a      store.Append
		inline func(context.Context, store.Tx, []store.Record) error
	}{
		{"with a command id", claimsMore(keyedAppend("1", 5, "k2", "added")), nil},
		{"with an inline callback", claimsMore(store.Append{Writes: keyedAppend("1", 5, "", "added").Writes}), noSQL},
		{"claimed as new", claimsMore(keyedAppend("1", 0, "k3", "added")), noSQL},
		{"without events", claimsMore(keyedAppend("1", 5, "k4")), nil},
	} {
		waited, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := s.Append(waited, c.a, c.inline)
		cancel()
		if !errors.Is(err, store.ErrVersionConflict) {
			t.Errorf("%s: %v, want ErrVersionConflict without waiting", c.name, err)
		}
	}
}

// A refused command sent together with its COMMIT must leave nothing behind:
// no key, no stream row, no event, no unique value, no view row.
func TestRefusedAppendCommitsNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: "summary", Version: 1}}); err != nil {
		t.Fatal(err)
	}
	writes := func(a store.Append, value string) store.Append {
		ref := a.Writes[0].Stream
		a.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: ref, Claim: []string{value}}}
		a.Views = []store.ViewMutation{{View: "summary", Version: 1, Upserts: []store.ViewRow{{Key: ref.ID, Data: []byte(value)}}}}
		return a
	}
	// One connection runs every statement often enough to use generic plans.
	for i := range 8 {
		if _, err := s.Append(ctx, writes(keyedAppend("1", uint64(i), fmt.Sprint("ok", i), "added"), "first"), nil); err != nil {
			t.Fatalf("accepted append %d: %v", i, err)
		}
	}
	if err := s.Delete(ctx, store.StreamRef{Type: "cart", ID: "gone"}, nil); err != nil {
		t.Fatal(err)
	}
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, c := range []struct {
		name string
		a    store.Append
		want error
	}{
		{"recorded key on a new stream", writes(keyedAppend("new", 0, "ok0", "added"), "dup"), store.ErrDuplicateCommand},
		{"recorded key on its stream", writes(keyedAppend("1", 8, "ok0", "added"), "dup"), store.ErrDuplicateCommand},
		{"recorded key without events", keyedAppend("1", 8, "ok0"), store.ErrDuplicateCommand},
		{"stale version", writes(keyedAppend("1", 3, "stale", "added"), "stale"), store.ErrVersionConflict},
		{"stale version on a new stream", writes(keyedAppend("new", 3, "stale", "added"), "stale"), store.ErrVersionConflict},
		{"stale version without events", keyedAppend("1", 3, "stale"), store.ErrVersionConflict},
		{"deleted stream", writes(keyedAppend("gone", 0, "deleted", "added"), "gone"), store.ErrDeleted},
	} {
		if _, err := s.Append(ctx, c.a, nil); !errors.Is(err, c.want) {
			t.Fatalf("%s: %v, want %v", c.name, err, c.want)
		}
		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("%s: %d connections still acquired", c.name, got)
		}
		if n := count(`SELECT count(*) FROM urdr_commands WHERE key NOT LIKE 'ok%'`); n != 0 {
			t.Errorf("%s: %d refused keys recorded", c.name, n)
		}
		if n := count(`SELECT count(*) FROM urdr_streams WHERE stream_id <> '1'`); n != 0 {
			t.Errorf("%s: %d stream rows left", c.name, n)
		}
		if n := count(`SELECT count(*) FROM urdr_events`); n != 8 {
			t.Errorf("%s: %d events, want 8", c.name, n)
		}
		if n := count(`SELECT count(*) FROM urdr_unique WHERE value <> 'first'`); n != 0 {
			t.Errorf("%s: %d unique values left", c.name, n)
		}
		if data, ok, err := s.GetView(ctx, "summary", 1, "1"); err != nil || !ok || string(data) != "first" {
			t.Errorf("%s: view = %q, %v, %v", c.name, data, ok, err)
		}
		for _, id := range []string{"new", "gone"} {
			if _, ok, err := s.GetView(ctx, "summary", 1, id); err != nil || ok {
				t.Errorf("%s: view row %s = %v, %v", c.name, id, ok, err)
			}
		}
	}
	if _, err := s.Append(ctx, writes(keyedAppend("1", 8, "ok8", "added"), "first"), nil); err != nil {
		t.Fatalf("append after refusals: %v", err)
	}
}

// A step can start while another process is still recording its result.
// The winner is then absent from the losing statement's initial snapshot.
func TestRecordStepReturnsConcurrentWinnerInOneCall(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s, calls := tracedStore(t)

	// Keep the writer and the lock check out of the call count.
	cfg := s.Pool().Config().ConnConfig
	cfg.Tracer = nil
	writer, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close(ctx) }()
	tx, err := writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_steps (reactor, shard, seq, step_name, result_type, data)
		VALUES ('mail', 3, 7, 'send', 'x.v1.Receipt', 'first')`); err != nil {
		t.Fatal(err)
	}

	calls.calls.Store(0)
	done := make(chan error, 1)
	var got store.Step
	go func() {
		var err error
		got, err = s.RecordStep(ctx, store.Step{Reactor: "mail", Key: store.EventKey{Shard: 3, Seq: 7}, Name: "send", Data: []byte("second")})
		done <- err
	}()
	for blocked := false; !blocked; {
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || got.Type != "x.v1.Receipt" || string(got.Data) != "first" {
		t.Fatalf("RecordStep = %+v, %v", got, err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("recording a contested step used %d database calls, want 1", n)
	}
}

// A reaction records each step before it goes on: one statement, not a
// transaction of its own around it.
func TestRecordStepIsOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	key := store.EventKey{Shard: 3, Seq: 7}
	first := store.Step{Reactor: "mail", Key: key, Name: "send", Type: "x.v1.Receipt", Data: []byte("first")}
	calls.calls.Store(0)
	got, err := s.RecordStep(ctx, first)
	if err != nil || got.Type != first.Type || string(got.Data) != "first" {
		t.Fatalf("RecordStep = %+v, %v", got, err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("recording a step used %d database calls, want 1", n)
	}
	calls.calls.Store(0)
	again, err := s.RecordStep(ctx, store.Step{Reactor: "mail", Key: key, Name: "send", Type: "x.v1.Other", Data: []byte("second")})
	if err != nil || again.Type != first.Type || string(again.Data) != "first" || again.Reactor != "mail" || again.Key != key || again.Name != "send" {
		t.Fatalf("RecordStep again = %+v, %v; want the first record", again, err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("reading a recorded step used %d database calls, want 1", n)
	}
	if _, err := s.RecordStep(ctx, store.Step{Reactor: "mail", Key: key, Name: "empty"}); err != nil {
		t.Fatal(err)
	}
	steps, err := s.Steps(ctx, "mail", key)
	if err != nil || len(steps) != 2 {
		t.Fatalf("steps = %+v, %v; want two", steps, err)
	}
}

// A rejection is recorded by one statement: its key decides between two
// writers, and an expired record gives way.
func TestRejectIsOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	ref := store.StreamRef{Type: "cart", ID: "1"}
	o := store.Outcome{Key: "k", Command: "x.v1.Do", RequestHash: []byte("h"), Rejection: []byte("no"),
		Streams: []store.StreamVersion{{Stream: ref}}}
	calls.calls.Store(0)
	if err := s.Reject(ctx, o, nil, 0); err != nil {
		t.Fatal(err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("recording a rejection used %d database calls, want 1", n)
	}
	again := o
	again.Rejection = []byte("other")
	calls.calls.Store(0)
	if err := s.Reject(ctx, again, nil, 0); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatalf("second rejection = %v, want ErrDuplicateCommand", err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("a duplicate rejection used %d database calls, want 1", n)
	}
	// The refusal comes with the outcome recorded under the key.
	if taken := new(*store.DuplicateCommandError); !errors.As(s.Reject(ctx, again, nil, 0), taken) || string((*taken).Outcome.Rejection) != "no" {
		t.Errorf("a duplicate rejection came with %+v, want the outcome recorded first", *taken)
	}
	// A rejection that depends on its stream's version is one call too,
	// recorded or refused.
	for _, c := range []struct {
		key     string
		version uint64
		want    error
	}{{"stale", 1, store.ErrVersionConflict}, {"fresh", 0, nil}} {
		at := o
		at.Key = c.key
		calls.calls.Store(0)
		if err := s.Reject(ctx, at, []store.StreamVersion{{Stream: ref, Version: c.version}}, 0); !errors.Is(err, c.want) {
			t.Errorf("a rejection at version %d of a stream without events = %v, want %v", c.version, err, c.want)
		}
		if n := calls.calls.Load(); n != 1 {
			t.Errorf("a rejection at version %d used %d database calls, want 1", c.version, n)
		}
	}
	got, ok, err := s.Outcome(ctx, "k", 0)
	if err != nil || !ok || string(got.Rejection) != "no" || got.Command != "x.v1.Do" || got.Streams[0].Stream != ref || string(got.RequestHash) != "h" {
		t.Fatalf("outcome = %+v, %v, %v; want the first rejection", got, ok, err)
	}
	// Within the retention the record stands; past it the key is free again.
	if err := s.Reject(ctx, again, nil, time.Hour); !errors.Is(err, store.ErrDuplicateCommand) {
		t.Fatalf("rejection within the retention = %v, want ErrDuplicateCommand", err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE urdr_commands SET recorded_at = now() - interval '2 hours' WHERE key = 'k'`); err != nil {
		t.Fatal(err)
	}
	if err := s.Reject(ctx, again, nil, time.Hour); err != nil {
		t.Fatalf("rejection after the retention: %v", err)
	}
	if got, _, _ := s.Outcome(ctx, "k", 0); string(got.Rejection) != "other" {
		t.Errorf("outcome after the retention = %q, want the new rejection", got.Rejection)
	}
}

// An inline callback gets a pgx.Tx inside the transaction that BEGIN opened
// in the append's batch.
func TestInlineCallbackRunsInTheAppendsTransaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE notes (id text PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	count := func(query string) (n int) {
		t.Helper()
		if err := s.Pool().QueryRow(ctx, query).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// A statement that failed fails the append, even if the callback hides
	// the error: nothing is stored.
	_, err := s.Append(ctx, keyedAppend("1", 0, "k1", "added"), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		_ = tx.Exec(ctx, `INSERT INTO notes VALUES ('a')`)
		_ = tx.Exec(ctx, `INSERT INTO missing VALUES (1)`)
		return nil
	})
	var missing *pgconn.PgError
	if !errors.As(err, &missing) || missing.Code != "42P01" {
		t.Fatalf("append after a hidden failure = %v, want the failure of the statement on a missing table", err)
	}
	if n := count(`SELECT (SELECT count(*) FROM urdr_events) + (SELECT count(*) FROM urdr_commands) + (SELECT count(*) FROM notes)`); n != 0 {
		t.Fatalf("%d rows stored by an aborted append, want none", n)
	}

	// An error of the callback rolls everything back.
	failed := errors.New("no")
	if _, err := s.Append(ctx, keyedAppend("1", 0, "k1", "added"), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		if err := tx.Exec(ctx, `INSERT INTO notes VALUES ('a')`); err != nil {
			return err
		}
		return failed
	}); !errors.Is(err, failed) {
		t.Fatalf("append = %v, want the callback's error", err)
	}
	if n := count(`SELECT (SELECT count(*) FROM urdr_events) + (SELECT count(*) FROM urdr_commands) + (SELECT count(*) FROM notes)`); n != 0 {
		t.Fatalf("%d rows stored by a failed callback, want none", n)
	}

	// A nested transaction is a savepoint: rolled back it undoes its own
	// statements alone, committed it keeps them.
	calls.calls.Store(0)
	if _, err := s.Append(ctx, keyedAppend("1", 0, "k1", "added"), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		native := postgres.Tx(tx)
		if _, err := native.Exec(ctx, `INSERT INTO notes VALUES ('outer')`); err != nil {
			return err
		}
		undone, err := native.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := undone.Exec(ctx, `INSERT INTO notes VALUES ('undone')`); err != nil {
			return err
		}
		if err := undone.Rollback(ctx); err != nil {
			return err
		}
		if err := undone.Rollback(ctx); !errors.Is(err, pgx.ErrTxClosed) {
			return fmt.Errorf("second rollback of a nested transaction = %v, want ErrTxClosed", err)
		}
		kept, err := native.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := kept.Exec(ctx, `INSERT INTO notes VALUES ('kept')`); err != nil {
			return err
		}
		return kept.Commit(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	// The batch with BEGIN, four statements and three savepoint commands of
	// the callback, and COMMIT.
	if n := calls.calls.Load(); n != 9 {
		t.Errorf("%d database calls, want 9", n)
	}
	var notes []string
	rows, err := s.Pool().Query(ctx, `SELECT id FROM notes ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if notes, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(notes) != "[kept outer]" || count(`SELECT count(*) FROM urdr_events`) != 1 {
		t.Errorf("notes = %v with %d events, want [kept outer] with 1", notes, count(`SELECT count(*) FROM urdr_events`))
	}
}

// Large objects work in an inline callback's transaction, and a callback
// that ends the transaction itself fails the append.
func TestInlineCallbackUsesTheWholeOfPgxTx(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	var oid uint32
	if _, err := s.Append(ctx, keyedAppend("1", 0, "k1", "added"), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		native := postgres.Tx(tx)
		los := native.LargeObjects()
		var err error
		if oid, err = los.Create(ctx, 0); err != nil {
			return err
		}
		lo, err := los.Open(ctx, oid, pgx.LargeObjectModeWrite)
		if err != nil {
			return err
		}
		if _, err := lo.Write([]byte("urdr")); err != nil {
			return err
		}
		var one int
		if err := native.QueryRow(ctx, `SELECT 1`).Scan(&one); err != nil {
			return err
		}
		return lo.Close()
	}); err != nil {
		t.Fatal(err)
	}
	var data []byte
	if err := s.Pool().QueryRow(ctx, `SELECT lo_get($1)`, oid).Scan(&data); err != nil || string(data) != "urdr" {
		t.Fatalf("large object = %q, %v; want urdr", data, err)
	}

	_, err := s.Append(ctx, keyedAppend("2", 0, "k2", "added"), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
		native := postgres.Tx(tx)
		if err := native.Rollback(ctx); err != nil {
			return err
		}
		if _, err := native.Exec(ctx, `SELECT 1`); !errors.Is(err, pgx.ErrTxClosed) {
			return fmt.Errorf("statement after the rollback = %v, want ErrTxClosed", err)
		}
		if err := native.QueryRow(ctx, `SELECT 1`).Scan(new(int)); !errors.Is(err, pgx.ErrTxClosed) {
			return fmt.Errorf("query after the rollback = %v, want ErrTxClosed", err)
		}
		return nil
	})
	if !errors.Is(err, pgx.ErrTxClosed) {
		t.Fatalf("append whose callback rolled back = %v, want ErrTxClosed", err)
	}
	var events int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_events WHERE stream_id = '2'`).Scan(&events); err != nil || events != 0 {
		t.Fatalf("%d events of the rolled back append, %v; want none", events, err)
	}
}

// A background projection's round is two round trips: BEGIN with the read
// of its events, and what the projection executes with the checkpoint and
// COMMIT.
func TestAdvanceSendsBeginWithItsRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE applied (round text, seq bigint)`); err != nil {
		t.Fatal(err)
	}
	round := ""
	apply := func(ctx context.Context, tx store.Tx, records []store.Record, _ *store.ProjectionVersion) error {
		for _, r := range records {
			if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1, $2)`, round, int64(r.Seq)); err != nil {
				return err
			}
		}
		return nil
	}
	var shards []int16
	for i := range 3 {
		a := keyedAppend(fmt.Sprint(i), 0, "", "added")
		a.Outcome = nil
		records, err := s.Append(ctx, a, nil)
		if err != nil {
			t.Fatal(err)
		}
		shards = append(shards, records[0].Shard)
	}
	for _, versioned := range []bool{false, true} {
		name := fmt.Sprintf("one-%v", versioned)
		round = name
		calls.calls.Store(0)
		if n, err := s.AdvanceShard(ctx, name, shards[0], 10, versioned, apply); err != nil || n == 0 {
			t.Fatalf("AdvanceShard = %d, %v; want events applied", n, err)
		}
		if n := calls.calls.Load(); n != 2 {
			t.Errorf("a round on one shard (versioned %v) used %d database calls, want 2", versioned, n)
		}
		name = fmt.Sprintf("many-%v", versioned)
		round = name
		calls.calls.Store(0)
		if n, _, err := s.AdvanceShards(ctx, name, []int16{0, 1, 2, 3, shards[0], shards[1], shards[2]}, 100, versioned, apply); err != nil || n != 3 {
			t.Fatalf("AdvanceShards = %d, %v; want 3 events applied", n, err)
		}
		if n := calls.calls.Load(); n != 2 {
			t.Errorf("a round on several shards (versioned %v) used %d database calls, want 2", versioned, n)
		}
		var one, many int
		if err := s.Pool().QueryRow(ctx, `SELECT count(*) FILTER (WHERE round LIKE 'one-%'), count(*) FILTER (WHERE round LIKE 'many-%') FROM applied WHERE round IN ($1, $2)`,
			fmt.Sprintf("one-%v", versioned), name).Scan(&one, &many); err != nil || one == 0 || many != 3 {
			t.Errorf("the rounds wrote %d and %d rows (%v), want some and 3", one, many, err)
		}
		// Nothing left to read: the batch and the rollback.
		calls.calls.Store(0)
		if n, err := s.AdvanceShard(ctx, name, shards[0], 10, versioned, apply); err != nil || n != 0 {
			t.Fatalf("AdvanceShard with nothing to read = %d, %v; want 0", n, err)
		}
		if n := calls.calls.Load(); n != 2 {
			t.Errorf("an empty round (versioned %v) used %d database calls, want 2", versioned, n)
		}
	}
}

// A reactor's round reads its position and its events in one round trip, and
// records its progress in three: BEGIN with the position check, the progress
// with its cleanup, and COMMIT.
func TestReactShardBoundsDatabaseCalls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	a := keyedAppend("1", 0, "", "added", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	shard := records[0].Shard
	wrote := 0
	react := func(_ context.Context, recs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
		return len(recs), func(context.Context, store.Writer) error { wrote++; return nil }, nil
	}
	calls.calls.Store(0)
	read, done, paused, err := s.ReactShard(ctx, "mailer", shard, 10, react)
	if err != nil || read != 2 || done != 2 || paused || wrote != 1 {
		t.Fatalf("ReactShard = %d read, %d done, paused %v, %v, %d writes; want 2, 2, false, nil, 1", read, done, paused, err, wrote)
	}
	if n := calls.calls.Load(); n != 2 {
		t.Errorf("a reactor's round used %d database calls, want 2", n)
	}
	if ok, err := s.Reached(ctx, "mailer", []store.EventKey{records[1].Key()}); err != nil || !ok {
		t.Fatalf("Reached = %v, %v; want the reactor past both events", ok, err)
	}
	// Nothing left to read is one round trip, and so is a paused reactor.
	calls.calls.Store(0)
	if read, _, _, err := s.ReactShard(ctx, "mailer", shard, 10, react); err != nil || read != 0 {
		t.Fatalf("ReactShard with nothing to read = %d, %v; want 0", read, err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("an empty round used %d database calls, want 1", n)
	}
	if err := s.Pause(ctx, "idle", ""); err != nil {
		t.Fatal(err)
	}
	calls.calls.Store(0)
	if read, _, paused, err := s.ReactShard(ctx, "idle", shard, 10, react); err != nil || read != 0 || !paused {
		t.Fatalf("ReactShard of a paused reactor = %d, paused %v, %v; want 0, true", read, paused, err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("a paused round used %d database calls, want 1", n)
	}
}

// A command's batch is the two settings of its transaction and a statement
// each for its id, its stream and its events: the outcome recorded under a
// taken id is read by the statement that claims it, and a refused command
// fails in the statement that checks its stream.
func TestACommandsBatchHasAStatementForItsIDItsStreamAndItsEvents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	unkeyed := keyedAppend("2", 0, "", "added")
	unkeyed.Outcome = nil
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE seen (stream text)`); err != nil {
		t.Fatal(err)
	}
	writes := func(ctx context.Context, tx store.Tx, records []store.Record) error {
		return tx.Exec(ctx, `INSERT INTO seen VALUES ($1)`, records[0].Stream.ID)
	}
	for _, step := range []struct {
		name   string
		a      store.Append
		inline func(context.Context, store.Tx, []store.Record) error
		want   int64
	}{
		{"with an id", keyedAppend("1", 0, "k1", "added"), nil, 5},
		{"with an id and no events", keyedAppend("1", 1, "k2"), nil, 5},
		{"with an id and a callback's statement", keyedAppend("1", 1, "k3", "added"), writes, 6},
		{"without an id", unkeyed, nil, 3},
	} {
		calls.calls.Store(0)
		calls.statements.Store(0)
		if _, err := s.Append(ctx, step.a, step.inline); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if got := calls.calls.Load(); got != 1 {
			t.Errorf("%s: %d round trips, want 1", step.name, got)
		}
		if got := calls.statements.Load(); got != step.want {
			t.Errorf("%s: %d statements, want %d", step.name, got, step.want)
		}
	}
}

// The statement that claims a command's id does not look for the id it has
// just claimed: a search of the key's index for it leaves a predicate lock on
// a page of the index, and commands with other ids then conflict.
func TestACommandsClaimLeavesNoPredicateLockOnItsKeysIndex(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, `CREATE FUNCTION check_claim_predicate() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND mode='SIReadLock'
 AND relation IN ('urdr_commands'::regclass, 'urdr_commands_pkey'::regclass)) THEN
 RAISE EXCEPTION 'a command claim predicate locks its key';
 END IF;
 RETURN NEW;
 END $$;
 CREATE TRIGGER check_claim_predicate BEFORE INSERT ON urdr_events
 FOR EACH ROW EXECUTE FUNCTION check_claim_predicate()`)
	if err != nil {
		t.Fatal(err)
	}
	// More appends than PostgreSQL plans for their values, after which it
	// may keep one plan for all.
	for i := range 12 {
		var inline func(context.Context, store.Tx, []store.Record) error
		if i%2 == 1 {
			inline = func(context.Context, store.Tx, []store.Record) error { return nil }
		}
		if _, err := s.Append(ctx, keyedAppend("1", uint64(i), fmt.Sprintf("k%d", i), "added"), inline); err != nil {
			t.Fatal(err)
		}
	}
}

// What a background projection's round executes is sent with its checkpoint:
// a statement that fails fails the round, which is run once more with each
// statement sent as it is executed, so that the failure is its Exec's. The
// round leaves nothing behind and its checkpoint where it was. A read
// through the Tx sees what the round executed before it.
// A background view's round reads its events, prefetches the rows it folds
// into, and sends their writes with its checkpoint and COMMIT.
func TestAViewsRoundIsThreeDatabaseCalls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: "summary", Version: 1}}); err != nil {
		t.Fatal(err)
	}
	a := keyedAppend("1", 0, "", "added", "added", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls.calls.Store(0)
	n, err := s.AdvanceShard(ctx, "summary", records[0].Shard, 10, false, func(ctx context.Context, tx store.Tx, records []store.Record, _ *store.ProjectionVersion) error {
		if _, err := s.GetViewsTx(ctx, tx, "summary", 1, []string{"1"}); err != nil {
			return err
		}
		for _, r := range records {
			m := store.ViewMutation{View: "summary", Version: 1, Upserts: []store.ViewRow{{Key: r.Stream.ID, Data: r.Data}}}
			if err := s.ApplyViewsTx(ctx, tx, []store.ViewMutation{m}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || n != 3 {
		t.Fatalf("the round = %d, %v; want 3 events applied", n, err)
	}
	if got := calls.calls.Load(); got != 3 {
		t.Errorf("a view's round used %d database calls, want 3", got)
	}
	if _, ok, err := s.GetView(ctx, "summary", 1, "1"); err != nil || !ok {
		t.Fatalf("the view's row: %v, %v", ok, err)
	}
}

func TestAProjectionRoundsStatementsAreSentWithItsCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE applied (seq bigint PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	a := keyedAppend("1", 0, "", "added", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	shard := records[0].Shard
	var runs, failedIn int
	twice := func(ctx context.Context, tx store.Tx, records []store.Record, _ *store.ProjectionVersion) error {
		runs++
		for i := range 2 {
			if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1)`, int64(records[0].Seq)); err != nil {
				failedIn = i + 1
				return err
			}
		}
		return nil
	}
	var violation *pgconn.PgError
	if n, err := s.AdvanceShard(ctx, "p", shard, 10, false, twice); !errors.As(err, &violation) || violation.Code != "23505" || n != 0 {
		t.Fatalf("a round with a failing statement = %d, %v; want a unique violation", n, err)
	}
	if runs != 2 || failedIn != 2 {
		t.Fatalf("the round ran %d times and its Exec %d failed, want the second Exec of a second run", runs, failedIn)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the failed round left %d rows, %v", rows, err)
	}
	reads := func(ctx context.Context, tx store.Tx, records []store.Record, _ *store.ProjectionVersion) error {
		for _, r := range records {
			if err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1)`, int64(r.Seq)); err != nil {
				return err
			}
		}
		var seen int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&seen); err != nil {
			return err
		}
		if seen != len(records) {
			return fmt.Errorf("a read in the round saw %d of its %d rows", seen, len(records))
		}
		return nil
	}
	if n, err := s.AdvanceShard(ctx, "p", shard, 10, false, reads); err != nil || n != 2 {
		t.Fatalf("the round again = %d, %v; want 2 events applied", n, err)
	}
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM applied`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("the round left %d rows, %v; want 2", rows, err)
	}
}
