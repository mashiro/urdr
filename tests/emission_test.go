package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

func changeEmission(t *testing.T, app *urdr.App, id string, opts ...ops.EmissionChangeOption) {
	t.Helper()
	change, err := ops.BeginEmissionChange(t.Context(), app, id, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := change.Complete(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
}

// deployment is one version of an application on a Cell that others share.
type deployment struct {
	*fixture
	mu      sync.Mutex
	handled []string
}

// onDeployments runs a test that opens several deployments of one Cell.
func onDeployments(t *testing.T, test func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment)) {
	t.Helper()
	db, another := testStore(t)
	test(t, func(wrap func(urdr.Cell) urdr.Cell) *deployment {
		cell := another()
		if err := cell.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if wrap != nil {
			cell = wrap(cell)
		}
		return &deployment{fixture: newFixtureFor(db, func() urdr.Cell { return cell })}
	})
}

func (r *deployment) note(what string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handled = append(r.handled, what)
}

func (r *deployment) notes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Sorted(slices.Values(r.handled))
}

// onMoney registers a required action for the MoneyIn events.
func (r *deployment) onMoney() {
	receipts := urdr.NewAction(r.app, "receipts", urdr.WithRequiredProcessing())
	urdr.On(receipts, r.accounts, (*testv1.AccountEvent).GetMoneyIn, "send-receipt", func(_ context.Context, a urdr.ActionContext, _ *testv1.MoneyIn) error {
		r.note(a.ID)
		return nil
	})
}

// moneyIn is a command that stores a MoneyIn.
func (r *deployment) moneyIn() func(ctx context.Context, id string) error {
	c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, func(Account, context.Context, *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.MoneyIn_builder{Cents: 100}.AccountEvent()), nil
	})
	return func(ctx context.Context, id string) error {
		_, err := c.Execute(ctx, testv1.GetAccountRequest_builder{AccountId: id}.Build())
		return err
	}
}

// A release with another upcaster neither writes nor takes work until an
// operation makes the Cell follow it. Then the former release does not.
func TestUpcasterVersion(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		observed := func(r *deployment) {
			urdr.Observe(urdr.NewView(r.app, "amounts"), r.accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				r.note(fmt.Sprint(d.Event.GetDeposited().GetAmount()))
				return nil
			})
		}
		old, next := open(nil), open(nil)
		observed(old)
		observed(next)
		old.accounts.SnapshotEvery(1, "v1")
		next.accounts.SnapshotEvery(1, "v1")
		next.accounts.Upcast("cents", centsInPlace, urdr.WithSameCases)
		old.migrate(t)
		deposit(t, old.fixture, "a", 1)
		next.migrate(t)

		wantCode(t, ops.CheckEmission(ctx, next.app), connect.CodeFailedPrecondition)
		_, err := next.deposit.Execute(ctx, depositReq("a", 2))
		wantCode(t, err, connect.CodeUnavailable)
		run(t, next.app)
		run(t, old.app)
		urdrtest.Settle(t, old.app)
		if got := old.notes(); !slices.Equal(got, []string{"1"}) || len(next.notes()) != 0 {
			t.Fatal("before the change:", got, next.notes())
		}
		saved, err := old.deposit.Execute(ctx, withID(depositReq("a", 3), "saved"))
		if err != nil {
			t.Fatal(err)
		}

		changeEmission(t, next.app, "cents")
		if err := ops.CheckEmission(ctx, next.app); err != nil {
			t.Fatal(err)
		}
		// Its cached contract is out of date, and so is its upcaster.
		_, err = old.deposit.Execute(ctx, depositReq("a", 4))
		wantCode(t, err, connect.CodeUnavailable)
		if again, err := old.deposit.Execute(ctx, withID(depositReq("a", 3), "saved")); err != nil || again.Token != saved.Token {
			t.Fatal("a recorded outcome:", again, err)
		}
		// The snapshot has the state of the former upcaster.
		if res := deposit(t, next.fixture, "a", 5); res.State.Balance != 900 {
			t.Fatal("balance", res.State.Balance, "want 900")
		}
		urdrtest.Settle(t, next.app)
		if got := next.notes(); !slices.Contains(got, "500") {
			t.Fatal("after the change:", got, old.notes())
		}
		if slices.Contains(old.notes(), "5") {
			t.Fatal("the former release got an event of the new contract")
		}
	})
}

// An event with required processing is not stored before its handler is part of
// the contract, and the handler gets every event from then on.
func TestRequiredProcessing(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		oldMoney := old.moneyIn()
		old.migrate(t)
		deposit(t, old.fixture, "a", 1)
		if err := oldMoney(ctx, "before"); err != nil {
			t.Fatal(err)
		}

		next := open(nil)
		next.onMoney()
		money := next.moneyIn()
		next.migrate(t)
		wantCode(t, ops.CheckEmission(ctx, next.app), connect.CodeFailedPrecondition)
		change, err := ops.BeginEmissionChange(ctx, next.app, "receipts")
		if err != nil {
			t.Fatal(err)
		}
		// Only the one case is closed, for every release.
		wantCode(t, oldMoney(ctx, "closed"), connect.CodeUnavailable)
		wantCode(t, money(ctx, "closed"), connect.CodeUnavailable)
		deposit(t, old.fixture, "a", 1)
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(change.Complete(ctx), oldMoney(ctx, "b"), money(ctx, "c")); err != nil {
			t.Fatal(err)
		}
		run(t, next.app)
		urdrtest.Settle(t, next.app)
		if got := next.notes(); !slices.Contains(got, "b") || !slices.Contains(got, "c") {
			t.Fatal(got)
		}

		// A later release without the handler does not end the obligation.
		later := open(nil)
		later.migrate(t)
		changeEmission(t, later.app, "nothing")
		changeEmission(t, later.app, "no-receipts", ops.WithEndedProcessing("receipts", "send-receipt", "account"))
		contract, err := later.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
		if err != nil || len(contract.GetContract().GetRequired()) != 1 || contract.GetContract().GetRequired()[0].GetUntilOperation() == 0 {
			t.Fatal(contract, err)
		}
	})
}

// A new stream type starts with its required processing. A process that writes
// before anybody has placed the handler gets no event stored.
func TestRequiredProcessingOfANewStreamType(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, another := testStore(t)
	r := &deployment{fixture: newFixtureFor(db, another)}
	r.onMoney()
	if err := r.cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	_, err := r.deposit.Execute(ctx, depositReq("a", 1))
	wantCode(t, err, connect.CodeUnavailable)
	r.migrate(t)
	if err := ops.CheckEmission(ctx, r.app); err != nil {
		t.Fatal(err)
	}
	deposit(t, r.fixture, "a", 1)
}

// forgetfulCell loses the answer to every other call of a change.
type forgetfulCell struct {
	urdr.Cell
	calls atomic.Int64
}

func forget[R any](c *forgetfulCell, out *R, err error) (*R, error) {
	if err == nil && c.calls.Add(1)%2 == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "the answer got lost")
	}
	return out, err
}

func (c *forgetfulCell) BeginEmissionChange(ctx context.Context, r *v.BeginEmissionChangeRequest) (*v.BeginEmissionChangeResponse, error) {
	out, err := c.Cell.BeginEmissionChange(ctx, r)
	return forget(c, out, err)
}

func (c *forgetfulCell) ActivateEmission(ctx context.Context, r *v.ActivateEmissionRequest) (*v.ActivateEmissionResponse, error) {
	out, err := c.Cell.ActivateEmission(ctx, r)
	return forget(c, out, err)
}

// Work that is required under the former upcaster holds the change until its
// workers have done it.
func TestChangeWaitsForRequiredProcessing(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		old.onMoney()
		money := old.moneyIn()
		old.migrate(t)
		if err := money(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		next := open(nil)
		next.onMoney()
		next.accounts.Upcast("v1", centsInPlace)
		change, err := ops.BeginEmissionChange(ctx, next.app, "v1")
		if err != nil {
			t.Fatal(err)
		}
		run(t, next.app)
		short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		if err := change.Complete(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("the change did not wait:", err)
		}
		if len(next.notes()) != 0 {
			t.Fatal("the new release handled an event of the former contract")
		}
		run(t, old.app)
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		if got := old.notes(); !slices.Equal(got, []string{"a"}) {
			t.Fatal(got)
		}
	})
}
