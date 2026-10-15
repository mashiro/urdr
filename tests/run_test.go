package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// worker is an app on the fixture's database with the ledger projection and
// a counting reactor, as another process would set them up.
type worker struct {
	app     *urdr.App
	ledger  *urdr.Background
	mail    *urdr.Reactor
	reacted atomic.Int64
}

func newWorker(f *fixture) *worker {
	w := &worker{app: urdr.New(f.another())}
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](w.app, "account")
	w.ledger = urdr.NewBackground(w.app, "ledger")
	urdr.On(w.ledger, accounts, projectLedger)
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
	if ledgerRows(t, f.db) != 0 || passed(t, f.db, "ledger", res.Position) {
		t.Fatal("the web process projected the ledger, which it does not run")
	}

	worker := newWorker(f)
	run(t, worker.app, urdr.Only(worker.ledger))
	// Await works in the process that does not run the projection.
	if err := web.ledger.Await(awaitCtx(t), res.Position); err != nil {
		t.Fatal(err)
	}
	if ledgerRows(t, f.db) != 1 {
		t.Errorf("ledger rows = %d, want 1", ledgerRows(t, f.db))
	}
	if worker.reacted.Load() != 0 {
		t.Error("the worker reacted, which it does not run")
	}
}

func TestExceptLeavesTheScheduledCommandsToAnotherProcess(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t, ledgerTable)
	w := newWorker(f)
	run(t, w.app, urdr.Except(urdr.Schedules, w.ledger))

	if err := f.deposit.ScheduleAt(ctx, "bonus", time.Now(), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor runs", func() bool { return passed(t, f.db, "mail", res.Position) })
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
	if passed(t, f.db, "ledger", res.Position) {
		t.Error("the ledger advanced, which no process runs")
	}
}
