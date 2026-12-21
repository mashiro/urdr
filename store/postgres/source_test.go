package postgres_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// A process that migrated knows the database's identity from the read
// Migrate makes anyway: its first command does not read it. This holds for
// the process that creates the schema and for one that finds it there.
func TestMigrateLearnsTheDatabasesIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := postgrestest.Pool(t).Config()
	var ids []string
	for _, what := range []string{"creates the schema", "finds the schema"} {
		calls := &appendCalls{}
		c := cfg.Copy()
		c.ConnConfig.Tracer = calls
		pool, err := pgxpool.NewWithConfig(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		s := postgres.NewTestDatabase(pool)
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		calls.calls.Store(0)
		id := s.TestSource()
		if err != nil || id == "" {
			t.Fatalf("the process that %s: Source = %q, %v", what, id, err)
		}
		if n := calls.calls.Load(); n != 0 {
			t.Errorf("the process that %s read the identity in %d database calls after Migrate, want none", what, n)
		}
		ids = append(ids, id)
	}
	if ids[0] != ids[1] {
		t.Errorf("the identities are %q and %q, want one database's", ids[0], ids[1])
	}
}
