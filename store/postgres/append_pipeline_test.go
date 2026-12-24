package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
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
			s := postgres.NewTestDatabase(pool)
			if err := s.Migrate(ctx); err != nil {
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
			a := postgres.Append{Writes: []postgres.StreamAppend{{Stream: store.StreamRef{Type: "cart", ID: "retry"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}}
			records, err := s.AppendBatch(ctx, a)
			if retryable && err != nil {
				t.Fatal(err)
			}
			if !retryable {
				if err == nil {
					t.Fatal("non-retryable error was swallowed")
				}
				records, err = s.AppendBatch(ctx, a)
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
		t.Run(fmt.Sprintf("events=%d", events), func(t *testing.T) {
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
			s := postgres.NewTestDatabase(pool)
			if err := s.Migrate(ctx); err != nil {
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
			a := postgres.Append{Writes: []postgres.StreamAppend{{Stream: store.StreamRef{Type: "cart", ID: "counter"}}}}
			for range events {
				a.Writes[0].Events = append(a.Writes[0].Events, store.NewEvent{Case: "added", Data: []byte("event")})
			}
			for batch := range 2 {
				a.Writes[0].Expected = uint64(batch * events)
				records, err := s.AppendBatch(ctx, a)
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
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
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
	a := postgres.Append{Writes: []postgres.StreamAppend{{Stream: store.StreamRef{Type: "cart", ID: "claimed"}, Events: []store.NewEvent{{Case: "added", Data: []byte("event")}}}}, Outcome: &postgres.Outcome{Key: "append"}}
	if _, err := s.AppendBatch(ctx, a); err != nil {
		t.Fatal(err)
	}
	a.Outcome = &postgres.Outcome{Key: "reject", Rejection: []byte("rejected")}
	a.Writes[0].Expected = 1
	a.Writes[0].Events = nil
	if _, err := s.AppendBatch(ctx, a); err != nil {
		t.Fatal(err)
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
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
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
	a := postgres.Append{Writes: []postgres.StreamAppend{{Stream: store.StreamRef{Type: "cart", ID: "new"}, Events: []store.NewEvent{{Case: "created", Data: []byte("event")}}}}, Outcome: &postgres.Outcome{Key: "new"}}
	if _, err := s.AppendBatch(ctx, a); err != nil {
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
func tracedStore(t *testing.T) (*postgres.TestDatabase, *appendCalls) {
	t.Helper()
	ctx := t.Context()
	calls := &appendCalls{}
	pool := tracedPool(t, calls)
	t.Cleanup(pool.Close)
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s, calls
}

func keyedAppend(id string, expected uint64, key string, cases ...string) postgres.Append {
	ref := store.StreamRef{Type: "cart", ID: id}
	w := postgres.StreamAppend{Stream: ref, Expected: expected}
	for _, c := range cases {
		w.Events = append(w.Events, store.NewEvent{Case: c, Data: []byte(c)})
	}
	return postgres.Append{Writes: []postgres.StreamAppend{w}, Outcome: &postgres.Outcome{Key: key, Command: "x.v1.Do",
		Streams: []postgres.StreamVersion{{Stream: ref, Version: expected + uint64(len(cases)), Events: uint64(len(cases))}}}}
}

// A command with a command id sends its key claim, validation, sequence,
// events, unique claims and outcome together in one round trip.
func TestKeyedAppendBoundsDatabaseCalls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	steps := []struct {
		name   string
		a      postgres.Append
		events int
	}{
		{"new stream", keyedAppend("1", 0, "k1", "added", "added"), 2},
		{"existing stream", keyedAppend("1", 2, "k2", "added"), 1},
		{"no events", keyedAppend("1", 3, "k5"), 0},
	}
	withClaim := keyedAppend("1", 3, "k7", "added")
	withClaim.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: withClaim.Writes[0].Stream, Claim: []string{"a"}}}
	steps = append(steps, struct {
		name   string
		a      postgres.Append
		events int
	}{"unique claims", withClaim, 1})
	for _, step := range steps {
		calls.calls.Store(0)
		records, err := s.AppendBatch(ctx, step.a)
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if got := calls.calls.Load(); got != 1 {
			t.Errorf("%s: %d database calls, want 1", step.name, got)
		}
		if len(records) != step.events {
			t.Fatalf("%s: %d records, want %d", step.name, len(records), step.events)
		}
		w := step.a.Writes[0]
		for i, r := range records {
			if r.Version != w.Expected+uint64(i)+1 || r.Case != w.Events[i].Case || r.RecordedAt.IsZero() ||
				(i > 0 && r.Seq != records[i-1].Seq+1) {
				t.Errorf("%s: record %d = %+v", step.name, i, r)
			}
		}
		want := step.a.Outcome.Streams[0]
		if n := len(records); n > 0 {
			want.Seq = records[n-1].Seq
		}
		o, ok, err := s.Outcome(ctx, step.a.Outcome.Key, 0)
		if err != nil || !ok {
			t.Fatalf("%s: outcome = %v, %v", step.name, ok, err)
		}
		if o.Command != "x.v1.Do" || o.Streams[0] != want {
			t.Errorf("%s: outcome = %+v, want the stream %+v", step.name, o, want)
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
	if _, err := s.AppendBatch(ctx, taken); err != nil {
		t.Fatal(err)
	}
	claims := func(a postgres.Append) postgres.Append {
		a.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: a.Writes[0].Stream, Claim: []string{"a"}}}
		return a
	}
	if err := func() error {
		_, err := s.TestPool().Exec(ctx, "INSERT INTO urdr_deleted VALUES ($1,'cart','gone',now())", store.Shard(store.StreamRef{Type: "cart", ID: "gone"}, store.DefaultShards))
		return err
	}(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		a    postgres.Append
		want error
	}{
		{"recorded key", claims(keyedAppend("2", 0, "k1", "added")), postgres.ErrDuplicateCommand},
		{"recorded key on its stream", keyedAppend("1", 1, "k1", "added"), postgres.ErrDuplicateCommand},
		{"stale version", claims(keyedAppend("2", 3, "k2", "added")), postgres.ErrVersionConflict},
		{"existing stream claimed as new", claims(keyedAppend("1", 0, "k3", "added")), postgres.ErrVersionConflict},
		{"stale version without events", keyedAppend("1", 5, "k4"), postgres.ErrVersionConflict},
		{"deleted stream", claims(keyedAppend("gone", 0, "k5", "added")), postgres.ErrDeleted},
	} {
		_, err := s.AppendBatch(ctx, c.a)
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
	if _, err := s.AppendBatch(ctx, other); !s.IsUniqueViolation(err) {
		t.Errorf("claim of a taken value = %v, want a unique violation", err)
	}
}

// A stale command is refused from what it read. It must not queue behind the
// writers of its shard, or the unique values it would claim for
// locks it would only roll back.
func TestStaleAppendWaitsForNoLock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := tracedStore(t)
	ref := store.StreamRef{Type: "cart", ID: "1"}
	withWrites := func(a postgres.Append) postgres.Append {
		a.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: ref, Claim: []string{"a"}, Release: []string{"b"}}}
		return a
	}
	if _, err := s.AppendBatch(ctx, withWrites(keyedAppend("1", 0, "k1", "added"))); err != nil {
		t.Fatal(err)
	}
	writer, err := s.TestPool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(context.Background()) }()
	for _, lock := range []string{
		`UPDATE urdr_shards SET seq = seq`,
		`UPDATE urdr_unique SET value = value`,
		`INSERT INTO urdr_unique (namespace, value, stream_type, stream_id) VALUES ('sku', 'c', 'cart', 'other')`,
	} {
		if _, err := writer.Exec(ctx, lock); err != nil {
			t.Fatal(err)
		}
	}
	claimsMore := func(a postgres.Append) postgres.Append {
		a = withWrites(a)
		a.Uniques[0].Claim = []string{"a", "c"}
		a.Uniques[0].ReleaseAll = true
		return a
	}
	for _, c := range []struct {
		name string
		a    postgres.Append
	}{
		{"with a command id", claimsMore(keyedAppend("1", 5, "k2", "added"))},
		{"claimed as new", claimsMore(keyedAppend("1", 0, "k3", "added"))},
		{"without events", claimsMore(keyedAppend("1", 5, "k4"))},
	} {
		waited, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := s.AppendBatch(waited, c.a)
		cancel()
		if !errors.Is(err, postgres.ErrVersionConflict) {
			t.Errorf("%s: %v, want ErrVersionConflict without waiting", c.name, err)
		}
	}
}

// A refused command sent together with its COMMIT must leave nothing behind:
// no key, no stream row, no event, no unique value.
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
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	writes := func(a postgres.Append, value string) postgres.Append {
		ref := a.Writes[0].Stream
		a.Uniques = []store.UniqueOp{{Namespace: "sku", Stream: ref, Claim: []string{value}}}
		return a
	}
	// One connection runs every statement often enough to use generic plans.
	for i := range 8 {
		if _, err := s.AppendBatch(ctx, writes(keyedAppend("1", uint64(i), fmt.Sprint("ok", i), "added"), "first")); err != nil {
			t.Fatalf("accepted append %d: %v", i, err)
		}
	}
	if err := func() error {
		_, err := s.TestPool().Exec(ctx, "INSERT INTO urdr_deleted VALUES ($1,'cart','gone',now())", store.Shard(store.StreamRef{Type: "cart", ID: "gone"}, store.DefaultShards))
		return err
	}(); err != nil {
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
		a    postgres.Append
		want error
	}{
		{"recorded key on a new stream", writes(keyedAppend("new", 0, "ok0", "added"), "dup"), postgres.ErrDuplicateCommand},
		{"recorded key on its stream", writes(keyedAppend("1", 8, "ok0", "added"), "dup"), postgres.ErrDuplicateCommand},
		{"recorded key without events", keyedAppend("1", 8, "ok0"), postgres.ErrDuplicateCommand},
		{"stale version", writes(keyedAppend("1", 3, "stale", "added"), "stale"), postgres.ErrVersionConflict},
		{"stale version on a new stream", writes(keyedAppend("new", 3, "stale", "added"), "stale"), postgres.ErrVersionConflict},
		{"stale version without events", keyedAppend("1", 3, "stale"), postgres.ErrVersionConflict},
		{"deleted stream", writes(keyedAppend("gone", 0, "deleted", "added"), "gone"), postgres.ErrDeleted},
	} {
		if _, err := s.AppendBatch(ctx, c.a); !errors.Is(err, c.want) {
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
	}
	if _, err := s.AppendBatch(ctx, writes(keyedAppend("1", 8, "ok8", "added"), "first")); err != nil {
		t.Fatalf("append after refusals: %v", err)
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
	for _, step := range []struct {
		name string
		a    postgres.Append
		want int64
	}{
		{"with an id", keyedAppend("1", 0, "k1", "added"), 5},
		{"with an id and no events", keyedAppend("1", 1, "k2"), 5},
	} {
		calls.calls.Store(0)
		calls.statements.Store(0)
		if _, err := s.AppendBatch(ctx, step.a); err != nil {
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
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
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
		if _, err := s.AppendBatch(ctx, keyedAppend("1", uint64(i), fmt.Sprintf("k%d", i), "added")); err != nil {
			t.Fatal(err)
		}
	}
}

// interruptedBatch cuts the actual connection just before pgx sends an append.
type interruptedBatch struct {
	appendCalls
	armed atomic.Bool
}

func (c *interruptedBatch) TraceBatchStart(ctx context.Context, conn *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	if c.armed.Swap(false) {
		_ = conn.PgConn().Conn().Close()
	}
	return ctx
}

func TestARealDatabaseFailureLeavesTheCommandToRunAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	cut := &interruptedBatch{}
	cfg.ConnConfig.Tracer = cut
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := postgres.NewTestDatabase(pool)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	a := keyedAppend("1", 0, "cut", "added")
	cut.armed.Store(true)
	if _, err := db.AppendBatch(ctx, a); err == nil || cut.armed.Load() {
		t.Fatal("the append missed the interruption")
	}
	count := func(want int) {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM urdr_events").Scan(&n); err != nil || n != want {
			t.Fatalf("events=%d, %v, want %d", n, err, want)
		}
	}
	count(0)
	if _, err := db.AppendBatch(ctx, a); err != nil {
		t.Fatal(err)
	}
	count(1)
}

func TestUniqueSweepPages(t *testing.T) {
	ctx := t.Context()
	calls := new(appendCalls)
	pool := tracedPool(t, calls)
	open := func() urdr.Cell {
		cell, err := postgres.NewCell(ctx, pool)
		if err != nil {
			t.Fatal(err)
		}
		return cell
	}
	defer pool.Close()
	c := open()
	if _, err := c.SweepUnique(ctx, v.SweepUniqueRequest_builder{Poll: true}.Build()); err != nil {
		t.Fatal(err)
	}
	calls.calls.Store(0)
	for range 100 {
		if _, err := c.SweepUnique(ctx, v.SweepUniqueRequest_builder{Poll: true}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.calls.Load(); n != 0 {
		t.Fatal("idle database calls", n)
	}
	values := make([]string, 160)
	for i := range values {
		values[i] = fmt.Sprint(i)
	}
	commit := func(ver uint64, claims []string, all bool) {
		_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{
			Decisions: []*v.CommitDecisionRequest{v.CommitDecisionRequest_builder{Command: "reserve", CommandId: fmt.Sprint(ver), ExpectedVersion: ver, StreamType: "cart", StreamId: "one", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "add"}.Build()}}.Build()},
			Uniques:   []*v.UniqueChange{v.UniqueChange_builder{Namespace: "sku", Claim: claims, ReleaseAll: all}.Build()},
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int) {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM urdr_unique").Scan(&n); err != nil || n != want {
			t.Fatal(n, want, err)
		}
	}
	commit(0, values, false)
	commit(1, nil, true)
	check(160)
	poll := func() {
		page, err := c.SweepUnique(ctx, v.SweepUniqueRequest_builder{Poll: true}.Build())
		if err != nil || !page.GetProgress() {
			t.Fatal(page, err)
		}
	}
	poll()
	check(96)
	c = open()
	poll()
	check(32)
	poll()
	check(0)
}
