package postgres_test

import (
	"context"
	"testing"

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
	if n := calls.calls.Load(); n > 12 {
		t.Errorf("migrating a new database used %d database calls, want at most 12", n)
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

// A view's table and indexes are created in one database call, and its
// version is recorded in another.
func TestEnsuringAViewIsTwoDatabaseCalls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	spec := store.ViewSpec{Name: "summary", Version: 1, Indexes: []store.ViewIndex{
		{Name: "owner", Kind: store.IndexString}, {Name: "total", Kind: store.IndexInt64},
	}}
	for _, state := range []string{"new", "existing"} {
		calls.calls.Store(0)
		if err := s.EnsureView(ctx, spec); err != nil {
			t.Fatal(err)
		}
		if n := calls.calls.Load(); n != 2 {
			t.Errorf("ensuring a %s view used %d database calls, want 2", state, n)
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
			if err := s.Seed(ctx, c.reactor, c.newOnly); err != nil {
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
	// The lease taken and released, BEGIN, the statements and COMMIT.
	if n := calls.calls.Load(); n > 2+3 {
		t.Errorf("a reset used %d database calls, want at most 5", n)
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM urdr_followers WHERE name = 'p'`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the reset left %d shards of progress, %v", rows, err)
	}
}
