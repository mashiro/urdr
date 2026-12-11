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
