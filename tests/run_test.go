package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// worker is an app on the fixture's database with the ledger observer and
// a counting reactor, as another process would set them up.
type worker struct {
	app     *urdr.App
	ledger  *urdr.Reactor
	mail    *urdr.Reactor
	reacted atomic.Int64
}

func newWorker(f *fixture) *worker {
	w := &worker{app: urdr.New(f.another())}
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](w.app, "account")
	w.ledger = urdr.NewReactor(w.app, "ledger")
	urdr.Observe(w.ledger, accounts, ledgerWriter(f.db))
	w.mail = urdr.NewReactor(w.app, "mail")
	urdr.React(w.mail, accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		w.reacted.Add(1)
		return nil
	})
	return w
}

func TestOnlyRunsTheNamedFollowers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t, ledgerTable)
	// The web process reacts only; a worker process projects the ledger.
	web := newWorker(f)
	run(t, web.app, urdr.Only(web.mail))

	res, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the web process reacts", func() bool { return web.reacted.Load() == 1 })
	if ledgerRows(t, f.db) != 0 || passed(t, f.cell, "ledger", res.Token) {
		t.Fatal("the web process projected the ledger, which it does not run")
	}

	worker := newWorker(f)
	run(t, worker.app, urdr.Only(worker.ledger))
	// Await works in the process that does not run the observer.
	if err := web.ledger.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	if ledgerRows(t, f.db) != 1 {
		t.Errorf("ledger rows = %d, want 1", ledgerRows(t, f.db))
	}
	if worker.reacted.Load() != 0 {
		t.Error("the worker reacted, which it does not run")
	}
}

// An API deployment runs no background work: Only names nothing. A worker
// deployment registers the same application and runs all of it.
func TestOnlyWithoutFollowersLeavesAllWorkToTheWorkers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t, ledgerTable)
	api := newWorker(f)
	run(t, api.app, urdr.Only())
	run(t, f.app, urdr.Only())

	if _, err := scheduleNew(ctx, f.deposit, "bonus", time.Now(), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	// Another reactor's progress shows that time passed for the API's.
	other := urdr.New(f.another())
	witness := urdr.NewReactor(other, "witness")
	if err := other.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	run(t, other)
	if err := witness.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	s, err := api.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if api.reacted.Load() != 0 || passed(t, f.cell, "ledger", res.Token) || s.Overdue != 1 {
		t.Fatalf("reacted, overdue = %d, %d; want 0, 1: the API runs no background work", api.reacted.Load(), s.Overdue)
	}

	worker := newWorker(f)
	run(t, worker.app)
	run(t, f.app)
	// The API can wait for a reactor that only the worker runs.
	if err := api.ledger.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the worker reacts and the scheduled deposit is made", func() bool {
		return worker.reacted.Load() == 2 && f.balance(t, "1") == 6
	})
	if api.reacted.Load() != 0 {
		t.Error("the API reacted, which it does not run")
	}
}

func TestExceptLeavesTheScheduledCommandsToAnotherProcess(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t, ledgerTable)
	w := newWorker(f)
	run(t, w.app, urdr.Except(urdr.Schedules, w.ledger))

	if _, err := scheduleNew(ctx, f.deposit, "bonus", time.Now(), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor runs", func() bool { return passed(t, f.cell, "mail", res.Token) })
	s, err := w.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s.Overdue != 1 || f.balance(t, "1") != 1 {
		t.Errorf("overdue, balance = %d, %d; want 1, 1: the schedule waits for a process running schedules", s.Overdue, f.balance(t, "1"))
	}
	// Only() runs nothing but the schedules when asked.
	run(t, f.app, urdr.Only(urdr.Schedules))
	eventually(t, "the scheduled deposit is made", func() bool { return f.balance(t, "1") == 6 })
	if passed(t, f.cell, "ledger", res.Token) {
		t.Error("the ledger advanced, which no process runs")
	}
}
