package urdr_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// A reaction to an event its process appended, with no read, is to the event
// a read would give: decoded from what was stored, and through the stream's
// upcaster.
func TestAReactionReceivesTheUpcastEvent(t *testing.T) {
	t.Parallel()
	tr := newFixture(t)
	// A withdrawal is read as a deposit of nothing.
	tr.accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if e.HasWithdrawn() {
			return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{}.Build()}.Build()
		}
		return e
	})
	var deposits, withdrawals atomic.Int64
	urdr.React(urdr.NewReactor(tr.app, "bonus", urdr.WithWorkers(1)), tr.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.HasWithdrawn() {
			withdrawals.Add(1)
		}
		deposits.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	{
		was := deposits.Load()
		if _, err := tr.deposit.Execute(ctx, depositReq("a", 100)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction", func() bool { return deposits.Load() == was+1 })
	}
	was := deposits.Load()
	const n = 10
	for i := range n {
		if _, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the reaction to a withdrawal", func() bool { return deposits.Load() == was+int64(i)+1 })
	}
	if withdrawals.Load() != 0 {
		t.Errorf("%d reactions were to a withdrawal as the command made it, want every one upcast", withdrawals.Load())
	}
}

// A paused reactor passes nothing, the events no handler takes neither:
// its position stays until it is resumed.
func TestAPausedReactorPassesNoEvent(t *testing.T) {
	t.Parallel()
	tr := newFixtureOn(t, nil)
	var deposits atomic.Int64
	r := urdr.NewReactor(tr.app, "deposits", urdr.WithWorkers(1))
	urdr.ReactTo(r, tr.accounts, (*testv1.AccountEvent).GetDeposited, func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error {
		deposits.Add(1)
		return nil
	})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := awaitCtx(t)
	withdraw := func() string {
		t.Helper()
		res, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1))
		if err != nil {
			t.Fatal(err)
		}
		return res.Token
	}
	res, err := tr.deposit.Execute(ctx, depositReq("a", 100))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	// The reactor passes a withdrawal while it runs.
	if err := r.Await(ctx, withdraw()); err != nil {
		t.Fatal(err)
	}
	if err := r.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	withdraw()
	last := withdraw()
	urdrtest.Settle(t, tr.app)
	status, err := tr.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Reactors) != 1 || status.Reactors[0].Behind != 2 {
		t.Fatalf("the paused reactor is behind as %+v, want the two withdrawals since it was paused", status.Reactors)
	}
	if err := r.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, last); err != nil {
		t.Fatal(err)
	}
	if deposits.Load() != 1 {
		t.Errorf("the handler ran %d times, want once for the deposit", deposits.Load())
	}
}

// An upcaster may give a stored event another case, and a function that is
// no accessor of a case may return a message for some of a case's events:
// the reactor passes none of the events either could take.
func TestAReactorPassesNoEventAnUpcasterOrAFunctionMayTake(t *testing.T) {
	t.Parallel()
	tr := newFixture(t)
	// A withdrawal is read as a deposit of nothing.
	tr.accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if e.HasWithdrawn() {
			return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{}.Build()}.Build()
		}
		return e
	})
	var upcast, large atomic.Int64
	urdr.ReactTo(urdr.NewReactor(tr.app, "deposits"), tr.accounts, (*testv1.AccountEvent).GetDeposited,
		func(_ context.Context, _ urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			if d.GetAmount() == 0 {
				upcast.Add(1)
			}
			return nil
		})
	urdr.ReactTo(urdr.NewReactor(tr.app, "large"), tr.accounts,
		func(e *testv1.AccountEvent) *testv1.Deposited {
			if d := e.GetDeposited(); d.GetAmount() > 50 {
				return d
			}
			return nil
		},
		func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error {
			large.Add(1)
			return nil
		})
	tr.migrate(t)
	urdrtest.Run(t, tr.app)
	ctx := t.Context()
	for _, amount := range []int64{100, 10} {
		if _, err := tr.deposit.Execute(ctx, depositReq("a", amount)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tr.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, tr.app)
	if upcast.Load() != 1 || large.Load() != 1 {
		t.Errorf("reactions to the withdrawal read as a deposit = %d, to the deposit over 50 = %d; want 1 and 1", upcast.Load(), large.Load())
	}
}

// Another process's event that the store sees while the process waits for
// an append of its own does not wait for that append: one that takes long
// would keep the reactors from the events of every other process.
func TestAnotherProcesssEventDoesNotWaitForASlowAppend(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	slow, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	defer free()
	var entered sync.Once
	app := urdr.New(gatedStore{another(), func() { entered.Do(func() { close(slow); <-release }) }})
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var reacted atomic.Int32
	urdr.React(urdr.NewReactor(app, "bonus"), accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.ID == "other" {
			reacted.Add(1)
		}
		return nil
	})
	deposit := testv1.NewAccountServiceDepositCommand(accounts, Account.Deposit)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	done := make(chan error, 1)
	go func() {
		_, err := deposit.Execute(t.Context(), depositReq("slow", 1))
		done <- err
	}()
	<-slow
	// Another process appends meanwhile.
	other := urdr.New(another())
	elsewhere := testv1.NewAccountServiceDepositCommand(urdr.NewStream[Account, *testv1.AccountEvent](other, "account"), Account.Deposit)
	if _, err := elsewhere.Execute(t.Context(), depositReq("other", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reaction to the other process's event while the append is in flight", func() bool { return reacted.Load() == 1 })
	free()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
