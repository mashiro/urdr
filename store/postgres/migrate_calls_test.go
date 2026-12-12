package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// A new database's schema is sent together, not a statement at a time, and
// a migrated database is found migrated in one call.
func TestMigratingANewDatabaseSendsItsSchemaTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	calls := &appendCalls{}
	cfg.ConnConfig.Tracer = calls
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// The call that finds no schema, the schema with what a database starts
	// with, and the read of what it holds.
	if n := calls.calls.Load(); n > 3 {
		t.Errorf("migrating a new database used %d database calls, want at most 3", n)
	}
	calls.calls.Store(0)
	if err := postgres.New(pool).Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("migrating a migrated database used %d database calls, want 1", n)
	}
	// The schema is whole: a command's events are stored and read.
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
}

// A database keeps the number of shards it was migrated with: a store of
// another number is refused, on the database's schema version and on an
// older one, and leaves the database as it was.
func TestMigrateRefusesAnotherNumberOfShards(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	if err := postgres.New(pool, postgres.WithShards(4)).Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	refused := func() {
		t.Helper()
		err := postgres.New(pool, postgres.WithShards(8)).Migrate(ctx, nil)
		if err == nil || !strings.Contains(err.Error(), "database has 4 shards, store configured with 8") {
			t.Fatalf("Migrate with another number of shards = %v", err)
		}
		var shards int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM urdr_shards`).Scan(&shards); err != nil || shards != 4 {
			t.Fatalf("the database has %d shard rows, %v; want 4", shards, err)
		}
	}
	refused()
	if _, err := pool.Exec(ctx, `UPDATE urdr_meta SET value = '0' WHERE key = 'schema_version'`); err != nil {
		t.Fatal(err)
	}
	refused()
	var version string
	if err := pool.QueryRow(ctx, `SELECT value FROM urdr_meta WHERE key = 'schema_version'`).Scan(&version); err != nil || version != "0" {
		t.Fatalf("the refused migration left schema version %q, %v; want it untouched", version, err)
	}
	// The store of the database's number brings the schema up to date and
	// keeps the database's identity.
	var before, after string
	if err := pool.QueryRow(ctx, `SELECT value FROM urdr_meta WHERE key = 'source_id'`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	s := postgres.New(pool, postgres.WithShards(4))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if after, _ = s.Source(ctx); after != before || before == "" {
		t.Fatalf("the database's identity = %q after the migration, %q before", after, before)
	}
	if err := pool.QueryRow(ctx, `SELECT value FROM urdr_meta WHERE key = 'schema_version'`).Scan(&version); err != nil || version == "0" {
		t.Fatalf("schema version after the migration = %q, %v", version, err)
	}
}

// Two processes that migrate a new database with different numbers of
// shards take turns: the database has the first's number and its shards
// alone, and the other is refused.
func TestMigratingANewDatabaseWithTwoNumbersOfShardsKeepsOne(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	// Both find a new database, and wait here for the schema's lock.
	held, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(context.Background()) }()
	if _, err := held.Exec(ctx, `SELECT pg_advisory_xact_lock(1970431090)`); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, shards := range []int{4, 8} {
		go func() { results <- postgres.New(pool, postgres.WithShards(shards)).Migrate(ctx, nil) }()
	}
	// Advisory locks are a database's own: these are the two migrations.
	waiting, deadline := 0, time.Now().Add(30*time.Second)
	for waiting < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("%d migrations wait for the schema's lock, want 2", waiting)
		}
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_locks
			WHERE locktype = 'advisory' AND NOT granted
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := held.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	first, second := <-results, <-results
	if (first == nil) == (second == nil) {
		t.Fatalf("the migrations = %v and %v; want one refused", first, second)
	}
	if err := errors.Join(first, second); !strings.Contains(err.Error(), "shards, store configured with") {
		t.Fatalf("the refused migration = %v", err)
	}
	var count string
	var rows int
	if err := pool.QueryRow(ctx, `SELECT (SELECT value FROM urdr_meta WHERE key = 'shard_count'), (SELECT count(*) FROM urdr_shards)`).Scan(&count, &rows); err != nil {
		t.Fatal(err)
	}
	if count != strconv.Itoa(rows) {
		t.Fatalf("the database has %s shards and %d shard rows", count, rows)
	}
}

// A replay reads the shards that hold events: an empty database costs it
// no read for each of its shards.
func TestAReplayReadsNoShardWithoutEvents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	none := func(context.Context, store.Tx, []store.Record) error { return nil }
	replay := func() int64 {
		calls.calls.Store(0)
		if err := s.Replay(ctx, "p", nil, nil, nil, none); err != nil {
			t.Fatal(err)
		}
		return calls.calls.Load()
	}
	empty := replay()
	if empty > 10 {
		t.Errorf("a replay of an empty database used %d database calls, want at most 10", empty)
	}
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	// The shard's events, and the read that finds no more.
	if with := replay(); with > empty+2 {
		t.Errorf("a replay of one shard's events used %d database calls, %d on an empty database; want at most %d", with, empty, empty+2)
	}
}

// A view's table and indexes are created and its version is recorded in one
// database call, between the read that finds them missing and the read of
// the view's version; a view that has them costs the one read, whatever
// PostgreSQL made of the names, and waits for no writer of the view.
func TestEnsuringAViewIsOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	spec := store.ViewSpec{Name: "summary", Version: 1, Indexes: []store.ViewIndex{
		{Name: "owner", Kind: store.IndexString}, {Name: "total", Kind: store.IndexInt64},
	}}
	// Names PostgreSQL folds to lower case.
	folded := store.ViewSpec{Name: "Summary_Of_Totals", Version: 1, Indexes: []store.ViewIndex{
		{Name: "Owner", Kind: store.IndexString},
	}}
	specs := []store.ViewSpec{spec, folded}
	for _, c := range []struct {
		state string
		want  int64
	}{{"new", 3}, {"existing", 1}} {
		calls.calls.Store(0)
		if _, err := s.EnsureViews(ctx, specs); err != nil {
			t.Fatal(err)
		}
		if n := calls.calls.Load(); n != c.want {
			t.Errorf("ensuring %s views used %d database calls, want %d", c.state, n, c.want)
		}
	}
	// A command that has written the view and not committed holds the lock
	// CREATE INDEX IF NOT EXISTS would wait for.
	writing, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writing.Rollback(context.Background()) }()
	if _, err := writing.Exec(ctx, `INSERT INTO urdr_view_summary_v1 (key, data) VALUES ('held', '')`); err != nil {
		t.Fatal(err)
	}
	soon, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := s.EnsureViews(soon, specs); err != nil {
		t.Fatalf("ensuring views one of which is being written: %v", err)
	}
	if err := writing.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// An index added without a new version fails on the column the table
	// does not have, and the error names the view among those ensured.
	added := store.ViewSpec{Name: "summary", Version: 1, Indexes: append(slices.Clone(spec.Indexes), store.ViewIndex{Name: "at", Kind: store.IndexTime})}
	if _, err := s.EnsureViews(ctx, []store.ViewSpec{{Name: "other", Version: 1}, added}); err == nil || !strings.Contains(err.Error(), "ensure view summary v1") {
		t.Fatalf("ensuring a view with an index its table has no column for = %v", err)
	}
	// An index the view's table does not have is created, on a table whose
	// version has the column.
	wider := store.ViewSpec{Name: "summary", Version: 2, Indexes: append(slices.Clone(spec.Indexes), store.ViewIndex{Name: "at", Kind: store.IndexTime})}
	if active, err := s.EnsureViews(ctx, []store.ViewSpec{wider}); err != nil || active["summary"] != 1 {
		t.Fatalf("ensuring the view's next version = %v, %v; want version 1 active", active, err)
	}
	// A name that cannot be quoted in the query is recorded in a call of
	// its own.
	for _, name := range []string{"odd$v$name", "odd$v", "o'dd"} {
		odd := store.ViewSpec{Name: name, Version: 3}
		if _, err := s.EnsureViews(ctx, []store.ViewSpec{odd}); err != nil {
			t.Fatal(err)
		}
		if v, ok, err := s.ActiveViewVersion(ctx, odd.Name); err != nil || !ok || v != 3 {
			t.Fatalf("the view %s's active version = %d, %v, %v; want 3", name, v, ok, err)
		}
	}
	if v, ok, err := s.ActiveViewVersion(ctx, "summary"); err != nil || !ok || v != 1 {
		t.Fatalf("the view's active version = %d, %v, %v; want 1", v, ok, err)
	}
	// The table has its index columns: a row with them is written and found.
	m := store.ViewMutation{View: "summary", Version: 1, Indexes: spec.Indexes,
		Upserts: []store.ViewRow{{Key: "1", Data: []byte("x"), Indexes: map[string]any{"owner": "a", "total": int64(1)}}}}
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	a.Views = []store.ViewMutation{m}
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.GetView(ctx, "summary", 1, "1"); err != nil || !ok {
		t.Fatalf("the view's row: %v, %v", ok, err)
	}
}

// A reactor's seed is one database call, whether it seeds or finds itself
// seeded.
func TestSeedingAReactorIsOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	a := keyedAppend("1", 0, "", "added", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		reactor string
		newOnly bool
		at      int64
	}{{"all", false, 0}, {"new", true, 2}} {
		for _, state := range []string{"new", "seeded"} {
			calls.calls.Store(0)
			if err := s.Seed(ctx, map[string]bool{c.reactor: c.newOnly}); err != nil {
				t.Fatal(err)
			}
			if n := calls.calls.Load(); n != 1 {
				t.Errorf("seeding a %s reactor used %d database calls, want 1", state, n)
			}
		}
		var rows, at int64
		if err := s.Pool().QueryRow(ctx, `SELECT count(*), max(seq) FILTER (WHERE shard = $2) FROM urdr_followers WHERE name = $1`,
			c.reactor, records[0].Shard).Scan(&rows, &at); err != nil || rows != 64 || at != c.at {
			t.Errorf("the reactor %s has %d shards and is at %d on the events' shard, %v; want 64 and %d", c.reactor, rows, at, err, c.at)
		}
	}
	// A process seeds once, as it starts: its reactors are one statement
	// that its connection does not prepare.
	postgres.Pool(s).Reset()
	calls.calls.Store(0)
	calls.statements.Store(0)
	calls.prepares.Store(0)
	if err := s.Seed(ctx, map[string]bool{"all": true, "third": true, "fourth": false}); err != nil {
		t.Fatal(err)
	}
	// A batch would prepare its statements in a round trip before it.
	if n, q, p := calls.calls.Load(), calls.statements.Load(), calls.prepares.Load(); n != 1 || q != 1 || p != 0 {
		t.Errorf("seeding three reactors used %d database calls of %d statements and prepared %d, want 1, 1 and 0", n, q, p)
	}
	for name, want := range map[string]int64{"all": 0, "third": 2, "fourth": 0} {
		var rows, at int64
		if err := s.Pool().QueryRow(ctx, `SELECT count(*), max(seq) FILTER (WHERE shard = $2) FROM urdr_followers WHERE name = $1`,
			name, records[0].Shard).Scan(&rows, &at); err != nil || rows != 64 || at != want {
			t.Errorf("the reactor %s has %d shards and is at %d on the events' shard, %v; want 64 and %d", name, rows, at, err, want)
		}
	}
}

// A reset forgets the projection's progress, its failures and its skipped
// events in one database call.
func TestAResetForgetsAProjectionInOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	records, err := s.Append(ctx, a, nil)
	if err != nil {
		t.Fatal(err)
	}
	none := func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error { return nil }
	if n, err := s.AdvanceShard(ctx, "p", records[0].Shard, 10, false, none); err != nil || n != 1 {
		t.Fatalf("the round = %d, %v", n, err)
	}
	calls.calls.Store(0)
	if err := s.Reset(ctx, "p", nil, nil); err != nil {
		t.Fatal(err)
	}
	// The lease taken, BEGIN with the read of the version, and the
	// statements with COMMIT and the lease's release.
	if n := calls.calls.Load(); n > 1+2 {
		t.Errorf("a reset used %d database calls, want at most 3", n)
	}
	// The lease went with the commit.
	var leases int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_leases`).Scan(&leases); err != nil || leases != 0 {
		t.Fatalf("the reset left %d leases, %v", leases, err)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_followers WHERE name = 'p'`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the reset left %d shards of progress, %v", rows, err)
	}
}

// What a reset executes is sent together: its statements without arguments,
// a schema of several among them, as one query, and the others as a batch
// with the statements that forget the projection's progress.
func TestAResetsStatementsAreSentTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Pool().Exec(ctx, `CREATE TABLE a (n bigint PRIMARY KEY); CREATE TABLE b (n bigint PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	runs := 0
	schema := func(ctx context.Context, tx store.Tx) error {
		runs++
		if err := tx.Exec(ctx, `CREATE TABLE a (n bigint PRIMARY KEY); CREATE TABLE b (n bigint PRIMARY KEY)`); err != nil {
			return err
		}
		// A statement that ends in a comment does not take the next into it.
		if err := tx.Exec(ctx, `CREATE INDEX a_n ON a (n) -- by n`); err != nil {
			return err
		}
		if err := tx.Exec(ctx, `CREATE INDEX b_n ON b (n)`); err != nil {
			return err
		}
		return s.SetProjectionVersion(ctx, tx, "p", store.ProjectionVersion{Version: 2, Digest: "two"})
	}
	calls.calls.Store(0)
	if err := s.Reset(ctx, "p", []string{"a", "b"}, schema); err != nil {
		t.Fatal(err)
	}
	// The lease taken, BEGIN with the read of the version, the query, and
	// the batch with COMMIT and the lease's release.
	if n := calls.calls.Load(); n > 1+3 || runs != 1 {
		t.Errorf("a reset used %d database calls in %d runs, want at most 4 in one", n, runs)
	}
	if got, err := s.ProjectionVersions(ctx, []string{"p"}); err != nil || got["p"].Version != 2 {
		t.Fatalf("the reset recorded %v, %v; want version 2", got, err)
	}
	// A statement PostgreSQL refuses fails the Exec that executed it.
	failed := errors.New("the reset's second statement")
	err := s.Reset(ctx, "p", nil, func(ctx context.Context, tx store.Tx) error {
		if err := tx.Exec(ctx, `CREATE TABLE c (n bigint PRIMARY KEY)`); err != nil {
			return err
		}
		if err := tx.Exec(ctx, `CREATE TABLE a (n bigint PRIMARY KEY)`); err != nil {
			return fmt.Errorf("%w: %w", failed, err)
		}
		return nil
	})
	if !errors.Is(err, failed) {
		t.Fatalf("a reset with a failing statement = %v, want the failure of its Exec", err)
	}
	var exists bool
	if err := s.Pool().QueryRow(ctx, `SELECT to_regclass('c') IS NOT NULL`).Scan(&exists); err != nil || exists {
		t.Fatalf("the failed reset left its table: %v, %v", exists, err)
	}
	// A statement that fails beside COMMIT keeps the lease for the run that
	// follows, and the reset gives it back when it ends.
	runs = 0
	err = s.Reset(ctx, "p", nil, func(ctx context.Context, tx store.Tx) error {
		runs++
		var held int
		if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_leases`).Scan(&held); err != nil || held != 1 {
			return fmt.Errorf("run %d holds %d leases, %v", runs, held, err)
		}
		if err := tx.Exec(ctx, `INSERT INTO a VALUES ($1)`, "not a number"); err != nil {
			return fmt.Errorf("%w: %w", failed, err)
		}
		return nil
	})
	if !errors.Is(err, failed) || runs != 2 {
		t.Fatalf("a reset whose last statement fails = %v in %d runs, want the failure of its Exec in 2", err, runs)
	}
	var leases int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_leases`).Scan(&leases); err != nil || leases != 0 {
		t.Fatalf("the failed resets left %d leases, %v", leases, err)
	}
}

// A view whose name makes its table's or an index's name longer than
// PostgreSQL keeps (63 bytes) has a table for each version and its indexes
// all the same.
func TestAViewWithALongNameHasItsTablesAndIndexes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	name := "summary_of_" + strings.Repeat("long_", 12)
	indexes := []store.ViewIndex{{Name: "owner_of_" + strings.Repeat("far_", 12), Kind: store.IndexString}, {Name: "total", Kind: store.IndexInt64}}
	for version := int64(1); version <= 2; version++ {
		spec := store.ViewSpec{Name: name, Version: version, Indexes: indexes}
		if _, err := s.EnsureViews(ctx, []store.ViewSpec{spec}); err != nil {
			t.Fatal(err)
		}
		calls.calls.Store(0)
		if _, err := s.EnsureViews(ctx, []store.ViewSpec{spec}); err != nil {
			t.Fatal(err)
		}
		if n := calls.calls.Load(); n != 1 {
			t.Errorf("ensuring version %d again used %d database calls, want 1", version, n)
		}
		m := store.ViewMutation{View: name, Version: version, Indexes: indexes,
			Upserts: []store.ViewRow{{Key: "k", Data: fmt.Appendf(nil, "v%d", version), Indexes: map[string]any{indexes[0].Name: "a", "total": version}}}}
		if err := s.Migrate(ctx, func(ctx context.Context, tx store.Tx) error {
			return s.ApplyViewsTx(ctx, tx, []store.ViewMutation{m})
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Each version kept its own row.
	for version := int64(1); version <= 2; version++ {
		if data, ok, err := s.GetView(ctx, name, version, "k"); err != nil || !ok || string(data) != fmt.Sprintf("v%d", version) {
			t.Errorf("version %d's row = %q, %v, %v", version, data, ok, err)
		}
	}
	// A table for each version, each with its key's index and its two.
	var tables, perTable int
	if err := s.Pool().QueryRow(ctx, `
		SELECT count(DISTINCT tablename), count(*) / count(DISTINCT tablename)
		FROM pg_indexes WHERE tablename LIKE 'urdr_view_summary_of_%'`).Scan(&tables, &perTable); err != nil || tables != 2 || perTable != 3 {
		t.Errorf("%d tables with %d indexes each, %v; want 2 with 3", tables, perTable, err)
	}
}

// A projection's first build is its lease, the transaction's BEGIN with the
// read of its version, its schema, its other statements with the read of
// the shards that hold events, COMMIT with what its last events' handlers
// executed, and the lease given back.
func TestABuildBeginsWithItsVersionAndCommitsWithItsLastStatements(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	build := func(name string) int64 {
		t.Helper()
		version := store.ProjectionVersion{Version: 1, Digest: "d"}
		calls.calls.Store(0)
		err := s.Replay(ctx, name, nil, []string{name},
			func(ctx context.Context, tx store.Tx) error {
				if _, ok, err := s.ProjectionVersion(ctx, tx, name); err != nil || ok {
					return fmt.Errorf("the version before the build = %v, %v", ok, err)
				}
				if err := tx.Exec(ctx, "CREATE TABLE "+name+" (k TEXT PRIMARY KEY)"); err != nil {
					return err
				}
				return s.SetProjectionVersion(ctx, tx, name, version)
			},
			func(ctx context.Context, tx store.Tx, records []store.Record) error {
				for _, r := range records {
					if err := tx.Exec(ctx, "INSERT INTO "+name+" VALUES ($1)", r.Key().String()); err != nil {
						return err
					}
				}
				return nil
			})
		if err != nil {
			t.Fatal(err)
		}
		n := calls.calls.Load()
		got, err := s.ProjectionVersions(ctx, []string{name})
		if err != nil || got[name] != version {
			t.Fatalf("the version after the build = %v, %v", got, err)
		}
		return n
	}
	if n := build("first"); n > 5 {
		t.Errorf("a build on a database without events used %d database calls, want at most 5", n)
	}
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
	// The read of the shard's events more.
	if n := build("second"); n > 6 {
		t.Errorf("a build on a database with an event used %d database calls, want at most 6", n)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM second`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("the build's table has %d rows, %v; want 1", rows, err)
	}
}

// A database migrated by an earlier version is brought up to date: it gets
// the columns a new database has from the start.
func TestMigrateBringsAnOlderDatabaseUpToDate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool := postgrestest.Pool(t)
	s := postgres.New(pool)
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	columns := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM information_schema.columns
			WHERE (table_name, column_name) IN (('urdr_commands', 'request_hash'), ('urdr_timers', 'scheduled'),
			                                    ('urdr_timers', 'was_scheduled'), ('urdr_events', 'stored_at'))`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := columns(); n != 4 {
		t.Fatalf("a new database has %d of the columns, want 4", n)
	}
	if _, err := pool.Exec(ctx, `
		ALTER TABLE urdr_commands DROP COLUMN request_hash;
		ALTER TABLE urdr_timers DROP COLUMN scheduled, DROP COLUMN was_scheduled;
		ALTER TABLE urdr_events DROP COLUMN stored_at;
		UPDATE urdr_meta SET value = '0' WHERE key = 'schema_version'`); err != nil {
		t.Fatal(err)
	}
	if err := postgres.New(pool).Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if n := columns(); n != 4 {
		t.Fatalf("the database brought up to date has %d of the columns, want 4", n)
	}
	a := keyedAppend("1", 0, "", "added")
	if _, err := s.Append(ctx, a, nil); err != nil {
		t.Fatal(err)
	}
}

// A process records what it is made of in one database call, however many
// entries it has.
func TestRegisteringIsOneDatabaseCall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	entries := make([]store.RegistryEntry, 20)
	for i := range entries {
		entries[i] = store.RegistryEntry{Kind: store.KindCommand, Name: fmt.Sprintf("c%d", i), Digest: "d", Data: []byte("x"), Version: "v1"}
	}
	for range 2 {
		calls.calls.Store(0)
		if err := s.Register(ctx, entries); err != nil {
			t.Fatal(err)
		}
		if n := calls.calls.Load(); n != 1 {
			t.Errorf("registering %d entries used %d database calls, want 1", len(entries), n)
		}
	}
	got, err := s.Registry(ctx)
	if err != nil || len(got) != len(entries) {
		t.Fatalf("the registry has %d entries, %v; want %d", len(got), err, len(entries))
	}
}

// A purge runs once an hour, no more often than a pool replaces its
// connections, so the connection it is sent on has not sent it before.
func TestPurgingIsACallEachOnAConnectionThatHasNotPurged(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	if _, err := s.Append(ctx, keyedAppend("1", 0, "k1", "added"), nil); err != nil {
		t.Fatal(err)
	}
	postgres.Pool(s).Reset()
	calls.calls.Store(0)
	calls.prepares.Store(0)
	if err := s.Purge(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.PurgeRequests(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if n, p := calls.calls.Load(), calls.prepares.Load(); n != 2 || p != 0 {
		t.Errorf("purging used %d database calls and prepared %d statements, want 2 and 0", n, p)
	}
	// What is younger than the retention stays, what is older goes.
	if _, ok, err := s.Outcome(ctx, "k1", 0); err != nil || !ok {
		t.Fatalf("the outcome after a purge that keeps an hour: %v, %v", ok, err)
	}
	time.Sleep(20 * time.Millisecond)
	if err := s.Purge(ctx, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Outcome(ctx, "k1", 0); err != nil || ok {
		t.Fatalf("the outcome after a purge that keeps 10 ms: %v, %v", ok, err)
	}
}
