package urdr_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// A process that starts on a migrated database finds it migrated in one
// database call, one more for each reactor, and one for the versions of
// its projections.
func TestMigratingAMigratedDatabaseIsACallAndOneForEachOfItsParts(t *testing.T) {
	t.Parallel()
	calls := &dbCalls{}
	_, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
	build := func(projections, reactors int) *urdr.App {
		app := urdr.New(open())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		for i := range projections {
			name := "balances" + string(rune('a'+i))
			p := urdr.NewInline(app, name, urdr.WithSchema("CREATE TABLE IF NOT EXISTS "+name+" (k text PRIMARY KEY)", name))
			urdr.On(p, accounts, func(context.Context, store.Tx, urdr.Envelope[*testv1.AccountEvent]) error { return nil })
		}
		for i := range reactors {
			r := urdr.NewReactor(app, "mail"+string(rune('a'+i)))
			urdr.React(r, accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
		}
		return app
	}
	for _, c := range []struct {
		projections, reactors int
		want                  int64
	}{
		{0, 0, 1},
		{0, 3, 1 + 3},
		// The projections' versions are read together.
		{2, 3, 1 + 3 + 1},
	} {
		if err := build(c.projections, c.reactors).Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		calls.n.Store(0)
		if err := build(c.projections, c.reactors).Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := calls.n.Load(); n > c.want {
			t.Errorf("migrating again with %d projections and %d reactors used %d database calls, want at most %d",
				c.projections, c.reactors, n, c.want)
		}
	}
}
