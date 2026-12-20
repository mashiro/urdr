package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// A new database's schema is sent together, not a statement at a time, and
// a migrated database is found migrated in one call.
func TestMigratingANewDatabaseSendsItsSchemaTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	calls := &appendCalls{}
	pool := tracedPool(t, calls)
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

func TestMigrateRejectsFormerClusterMembers(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"partition_cell", "partition_endpoint"} {
		t.Run(key, func(t *testing.T) {
			s := postgrestest.Open(t)
			ctx := t.Context()
			if _, err := s.Pool().Exec(ctx, "INSERT INTO urdr_meta VALUES ($1,'old')", key); err != nil {
				t.Fatal(err)
			}
			if err := postgres.New(s.Pool()).Migrate(ctx, nil); err == nil || !strings.Contains(err.Error(), "former cluster member") {
				t.Fatalf("expected former cluster member error, got %v", err)
			}
		})
	}
}

func TestStandaloneSchema(t *testing.T) {
	t.Parallel()
	s := postgrestest.Open(t)
	ctx := t.Context()
	var obsolete int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname=current_schema() AND tablename IN
 ('urdr_routes','urdr_domains','urdr_cells','urdr_route_queue','urdr_route_replica','urdr_peer_replica',
  'urdr_partitions','urdr_imports','urdr_transfers','urdr_transfer_events','urdr_transfer_commands')`).Scan(&obsolete); err != nil || obsolete != 0 {
		t.Fatalf("obsolete tables = %d, err = %v", obsolete, err)
	}
	if err := postgres.New(s.Pool()).Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
}
