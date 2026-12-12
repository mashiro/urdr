package urdr_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// A process that starts on a migrated database finds it migrated in one
// database call, and uses one more for its reactors, one for the versions
// of its projections and one for its views, however many it has of each.
func TestMigratingAMigratedDatabaseIsACallAndOneForEachKindOfItsParts(t *testing.T) {
	t.Parallel()
	calls := &dbCalls{}
	pool, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
	build := func(projections, reactors, views int) *urdr.App {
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
		for i := range views {
			urdr.NewStreamView(app, accounts, "summary"+string(rune('a'+i)), projectAccountView)
		}
		return app
	}
	for _, c := range []struct {
		projections, reactors, views int
		want                         int64
	}{
		{0, 0, 0, 1},
		{0, 3, 0, 1 + 1},
		{2, 3, 0, 1 + 1 + 1},
		{2, 3, 4, 1 + 1 + 1 + 1},
	} {
		if err := build(c.projections, c.reactors, c.views).Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		app := build(c.projections, c.reactors, c.views)
		// New connections, as a process that starts has.
		pool.Reset()
		calls.n.Store(0)
		calls.prepares.Store(0)
		if err := app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		// What a process sends once as it starts is not prepared first: a
		// statement's preparation is a round trip of its own.
		if n := calls.prepares.Load(); n != 0 {
			t.Errorf("migrating again with %d projections, %d reactors and %d views prepared %d statements, want none",
				c.projections, c.reactors, c.views, n)
		}
		if n := calls.n.Load(); n > c.want {
			t.Errorf("migrating again with %d projections, %d reactors and %d views used %d database calls, want at most %d",
				c.projections, c.reactors, c.views, n, c.want)
		}
	}
}

// The first build of a projection by Migrate, and the rebuild of a view,
// send what their handlers execute with their reads of events: the
// statements cost no database call for each event.
func TestAFirstBuildAndAViewsRebuildSendTheirStatementsWithTheirReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	calls := &dbCalls{}
	_, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
	writer := urdr.New(open())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](writer, "account")
	opened := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount)
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	if err := writer.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := opened.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	const events = 12
	for range events {
		if _, err := deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	build := func(name string, writes bool) int64 {
		t.Helper()
		app := urdr.New(open())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		p := urdr.NewInline(app, name, urdr.WithSchema("CREATE TABLE "+name+" (k text PRIMARY KEY)", name))
		urdr.On(p, accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
			if !writes {
				return nil
			}
			return tx.Exec(ctx, "INSERT INTO "+name+" VALUES ($1)", e.Key().String())
		})
		calls.n.Store(0)
		if err := app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		return calls.n.Load()
	}
	// The statements of the events read last are sent before COMMIT.
	if quiet, writing := build("quiet", false), build("writing", true); writing > quiet+1 {
		t.Errorf("the first build of a projection writing a row for each of %d events used %d database calls, %d without the rows; want at most %d",
			events+1, writing, quiet, quiet+1)
	}

	app := urdr.New(open())
	accounts = urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	totals := urdr.NewView(app, "totals", urdr.InlineMode[*testv1.DomainTotalsView]())
	urdr.Project(totals, accounts, func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent]) error {
		amount := e.Event.GetDeposited().GetAmount()
		w.Update(e.ID, func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
			return testv1.DomainTotalsView_builder{Domain: e.ID, TotalBalance: cur.GetTotalBalance() + amount}.Build()
		})
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	calls.n.Store(0)
	if err := totals.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	// The lease taken and released, BEGIN, the reset, the shards, the
	// events, the rows the view folds into, its writes and COMMIT.
	if n := calls.n.Load(); n > 9 {
		t.Errorf("the rebuild of a view over %d events used %d database calls, want at most 9", events+1, n)
	}
	if v, ok, err := totals.Get(ctx, "1"); err != nil || !ok || v.GetTotalBalance() != events {
		t.Errorf("the rebuilt view = %v, %v, %v; want a balance of %d", v, ok, err, events)
	}
}

// Run seeds the reactors it runs once and together, in one span, and leaves
// a reactor it does not run without a position.
func TestRunSeedsTheReactorsItRunsTogether(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tr := newTraced(t)
	var reactors []*urdr.Reactor
	for _, name := range []string{"maila", "mailb", "mailc"} {
		r := urdr.NewReactor(tr.app, name)
		urdr.React(r, tr.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
		reactors = append(reactors, r)
	}
	// The schema alone: the application's Migrate would seed them all.
	if err := tr.another().Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.db.Exec(ctx, balancesTable); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, tr.app, urdr.Except(reactors[1]))
	if _, err := tr.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// Each of the two has reacted, so each has asked for the seeding.
	for _, name := range []string{"urdr.react maila", "urdr.react mailc"} {
		tr.span(t, name)
	}
	seeds := tr.named("urdr.seed")
	if len(seeds) != 1 || !isRoot(seeds[0]) {
		t.Fatalf("%d urdr.seed spans, want one trace of its own", len(seeds))
	}
	if got := attr(seeds[0], "urdr.reactors").AsStringSlice(); !slices.Equal(got, []string{"maila", "mailc"}) {
		t.Errorf("urdr.seed's reactors = %v, want those Run runs", got)
	}
	rows, err := tr.db.Query(ctx, `SELECT DISTINCT name FROM urdr_followers ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(names, []string{"maila", "mailc"}) {
		t.Errorf("the reactors with positions = %v, %v; want those Run runs", names, err)
	}
}

// staleViews is a store whose EnsureViews answers with the active versions
// it is given: what a process read before another activated a version.
type staleViews struct {
	store.Store
	active map[string]int64
}

func (s staleViews) EnsureViews(context.Context, []store.ViewSpec) (map[string]int64, error) {
	return s.active, nil
}

// A process that read a view's active version when it started, and comes to
// the view after another process rebuilt it, does not rebuild it again.
func TestAViewAnotherProcessRebuiltIsNotRebuiltAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	calls := &dbCalls{}
	_, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
	build := func(s store.Store, version int) *urdr.App {
		app := urdr.New(s)
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		urdr.NewStreamView(app, accounts, "summary", projectAccountView, urdr.WithViewVersion[*testv1.AccountView](version))
		return app
	}
	for _, version := range []int{1, 2} {
		if err := build(open(), version).Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// The rebuild of the second version, for what a rebuild costs.
	rebuilt := calls.n.Load()
	calls.n.Store(0)
	late := build(staleViews{Store: open(), active: map[string]int64{"summary": 1}}, 2)
	calls.n.Store(0)
	if err := late.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// The database found migrated, and the view's version read again.
	if n := calls.n.Load(); n > 2 {
		t.Errorf("migrating with an old read of the view's version used %d database calls, want at most 2 (both migrations before used %d)", n, rebuilt)
	}
	// A version the application is behind is refused there too.
	if err := build(staleViews{Store: open(), active: map[string]int64{"summary": 1}}, 2).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := build(open(), 3).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	err := build(staleViews{Store: open(), active: map[string]int64{"summary": 1}}, 2).Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "database is at version 3, application is at 2") {
		t.Fatalf("migrating behind the database's version = %v", err)
	}
}

// On a new database Migrate builds each projection in the database call
// that takes its lease and three more for a background projection, four
// for an inline one, beside the three of the database and the read of the
// projections' versions.
func TestMigratingANewDatabaseBuildsAProjectionInFewCalls(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		kind string
		each int64
	}{{"background", 1 + 3}, {"inline", 1 + 4}} {
		calls := &dbCalls{}
		_, open := testStore(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = calls })
		app := urdr.New(open())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		const projections = 5
		for i := range projections {
			name := c.kind + string(rune('a'+i))
			schema := urdr.WithSchema("CREATE TABLE IF NOT EXISTS "+name+" (k text PRIMARY KEY)", name)
			h := func(context.Context, store.Tx, urdr.Envelope[*testv1.AccountEvent]) error { return nil }
			if c.kind == "inline" {
				urdr.On(urdr.NewInline(app, name, schema), accounts, h)
			} else {
				urdr.On(urdr.NewBackground(app, name, schema), accounts, h)
			}
		}
		calls.n.Store(0)
		if err := app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n, want := calls.n.Load(), 3+1+projections*c.each; n > want {
			t.Errorf("migrating a new database with %d %s projections used %d database calls, want at most %d", projections, c.kind, n, want)
		}
	}
}
