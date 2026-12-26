package postgres_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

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
	s := postgres.NewTestDatabase(pool)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// The call that finds no schema, the schema with what a database starts
	// with, and the read of what it holds.
	if n := calls.calls.Load(); n > 3 {
		t.Errorf("migrating a new database used %d database calls, want at most 3", n)
	}
	calls.calls.Store(0)
	if err := postgres.NewTestDatabase(pool).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if n := calls.calls.Load(); n != 1 {
		t.Errorf("migrating a migrated database used %d database calls, want 1", n)
	}
	// The schema is whole: a command's events are stored and read.
	a := keyedAppend("1", 0, "", "added")
	a.Outcome = nil
	if _, err := s.AppendBatch(ctx, a); err != nil {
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
	if err := postgres.NewTestDatabase(pool, postgres.WithShards(4)).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	refused := func() {
		t.Helper()
		err := postgres.NewTestDatabase(pool, postgres.WithShards(8)).Migrate(ctx)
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
		go func() { results <- postgres.NewTestDatabase(pool, postgres.WithShards(shards)).Migrate(ctx) }()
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

// A database of another schema version holds positions and state that this
// version cannot read. It is refused and left as it was.
func TestMigrateRefusesAnotherSchemaVersion(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"0", "17", "18", "40", "41", "42", "43", "44", "45", "46", "47", "1000"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			pool := postgrestest.Pool(t)
			if err := postgres.NewTestDatabase(pool).Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `UPDATE urdr_meta SET value = $1 WHERE key = 'schema_version'`, version); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				err := postgres.NewTestDatabase(pool).Migrate(ctx)
				if err == nil || !strings.Contains(err.Error(), "schema version \""+version+"\"") {
					t.Fatalf("Migrate of schema version %s = %v", version, err)
				}
			}
			var kept string
			if err := pool.QueryRow(ctx, `SELECT value FROM urdr_meta WHERE key = 'schema_version'`).Scan(&kept); err != nil || kept != version {
				t.Fatalf("the refused migration left schema version %q, %v; want %q", kept, err, version)
			}
		})
	}
}

func TestMigrateRejectsFormerClusterMembers(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"partition_cell", "partition_endpoint"} {
		t.Run(key, func(t *testing.T) {
			s := postgres.NewTestDatabase(postgrestest.Pool(t))
			if err := s.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			if _, err := s.TestPool().Exec(ctx, "INSERT INTO urdr_meta VALUES ($1,'old')", key); err != nil {
				t.Fatal(err)
			}
			if err := postgres.NewTestDatabase(s.TestPool()).Migrate(ctx); err == nil || !strings.Contains(err.Error(), "former cluster member") {
				t.Fatalf("expected former cluster member error, got %v", err)
			}
		})
	}
}

func TestStandaloneSchema(t *testing.T) {
	t.Parallel()
	s := postgres.NewTestDatabase(postgrestest.Pool(t))
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var obsolete int
	if err := s.TestPool().QueryRow(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname=current_schema() AND tablename IN
 ('urdr_routes','urdr_domains','urdr_cells','urdr_route_queue','urdr_route_replica','urdr_peer_replica',
  'urdr_partitions','urdr_imports','urdr_transfers','urdr_transfer_events','urdr_transfer_commands')`).Scan(&obsolete); err != nil || obsolete != 0 {
		t.Fatalf("obsolete tables = %d, err = %v", obsolete, err)
	}
	if err := postgres.NewTestDatabase(s.TestPool()).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestBoundCellMigrationOnlyChecksIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	calls := &appendCalls{}
	pool := tracedPool(t, calls)
	t.Cleanup(pool.Close)
	cell, err := postgres.NewCell(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	calls.calls.Store(0)
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if n := calls.calls.Load(); n > 1 {
		t.Errorf("bound cell used %d database calls, want at most one", n)
	}
	if _, err := pool.Exec(ctx, "UPDATE urdr_meta SET value='changed' WHERE key='source_id'"); err != nil {
		t.Fatal(err)
	}
	if err := cell.Migrate(ctx); err == nil {
		t.Fatal("accepted changed source")
	}
}
