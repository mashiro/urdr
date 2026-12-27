package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// noting is a handler that takes notes of its processing ID and account.
func noting[V any](r *deployment, id string) func(context.Context, urdr.ActionContext, V) error {
	return func(_ context.Context, a urdr.ActionContext, _ V) error {
		r.note(id + " " + a.ID)
		return nil
	}
}

func (r *deployment) wantNotes(t *testing.T, want ...string) {
	t.Helper()
	if got := r.notes(); !slices.Equal(got, want) {
		t.Fatalf("handled %q, want %q", got, want)
	}
}

// Both releases run. The new one stands by until the operation hands the group
// over, and the former one stops without a restart. A rollback does the same in
// the other direction, and only the release with the handler of required work
// can write its events.
func TestReplaceAction(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		first := func(r *deployment) *urdr.Action {
			g := urdr.NewAction(r.app, "accounts")
			urdr.On(g, r.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", noting[*testv1.Deposited](r, "deposit"))
			return g
		}
		second := func(r *deployment) *urdr.Action {
			g := urdr.NewAction(r.app, "accounts", urdr.WithRequiredProcessing(), urdr.WithHandlerVersion(2))
			urdr.On(g, r.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", noting[*testv1.Deposited](r, "deposit"))
			urdr.On(g, r.accounts, (*testv1.AccountEvent).GetMoneyIn, "receipts", noting[*testv1.MoneyIn](r, "money"))
			return g
		}
		old, next := open(nil), open(nil)
		former, latter := first(old), second(next)
		oldMoney, money := old.moneyIn(), next.moneyIn()
		old.migrate(t)
		run(t, old.app)
		run(t, next.app)
		deposit(t, old.fixture, "a", 1)
		urdrtest.Settle(t, old.app)
		eventually(t, "the new release stands by", func() bool { return latter.Err() != nil })
		wantCode(t, next.app.Migrate(ctx), connect.CodeFailedPrecondition)

		changeEmission(t, next.app, "two", ops.WithReplace(latter))
		deposit(t, old.fixture, "b", 1)
		if err := errors.Join(oldMoney(ctx, "c"), next.app.Migrate(ctx), ops.CheckEmission(ctx, next.app)); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		old.wantNotes(t, "deposit a")
		next.wantNotes(t, "deposit b", "money c")
		if err := latter.Err(); err != nil {
			t.Fatal("the new owner still reports", err)
		}

		// Back to the first release. Its own code does the operation.
		changeEmission(t, old.app, "back", ops.WithReplace(former))
		wantCode(t, oldMoney(ctx, "d"), connect.CodeUnavailable)
		wantCode(t, money(ctx, "d"), connect.CodeUnavailable)
		deposit(t, next.fixture, "d", 1)
		urdrtest.Settle(t, old.app)
		old.wantNotes(t, "deposit a", "deposit d")
		next.wantNotes(t, "deposit b", "money c")

		// And forward again, without a new process.
		changeEmission(t, next.app, "again", ops.WithReplace(latter))
		if err := oldMoney(ctx, "e"); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		next.wantNotes(t, "deposit b", "money c", "money e")
	})
}

// A group splits while one of its streams is parked. Every answer to the
// operation gets lost once, and both halves handle the parked event.
func TestSplitAction(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		old, next := open(nil), open(func(c urdr.Cell) urdr.Cell { return &forgetfulCell{Cell: c} })
		failing := func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
			if a.ID == "bad" {
				return errors.New("not today")
			}
			return noting[*testv1.Deposited](old, "mail")(ctx, a, e)
		}
		whole := urdr.NewAction(old.app, "accounts")
		urdr.On(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "mail", failing)
		urdr.On(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](old, "ledger"))
		old.migrate(t)
		stop := run(t, old.app)
		deposit(t, old.fixture, "bad", 1)
		deposit(t, old.fixture, "good", 1)
		eventually(t, "the bad event is parked and the good one done", func() bool {
			return whole.Err() != nil && slices.Equal(old.notes(), []string{"ledger good", "mail good"})
		})

		mail := urdr.NewAction(next.app, "mail")
		urdr.On(mail, next.accounts, (*testv1.AccountEvent).GetDeposited, "mail", noting[*testv1.Deposited](next, "mail"))
		ledger := urdr.NewAction(next.app, "accounts")
		urdr.On(ledger, next.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](next, "ledger"))
		run(t, next.app)
		ctx := urdr.WithActor(awaitCtx(t), "user:42")
		if _, err := ops.BeginEmissionChange(ctx, next.app, "split", ops.WithSplit(ledger, mail)); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatal(err)
		}
		change, err := ops.BeginEmissionChange(ctx, next.app, "split", ops.WithSplit(ledger, mail))
		if err != nil {
			t.Fatal(err)
		}
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		wantHistory(t, next.app, v.RequestKind_REQUEST_KIND_GROUP_HANDOVER, "split", "mail", v.RunningOperation_STAGE_ACTIVATED, v.RunningOperation_STAGE_MOVED,
			v.RunningOperation_STAGE_FROZEN, v.RunningOperation_STAGE_FREEZING, v.RunningOperation_STAGE_CUT, v.RunningOperation_STAGE_CLOSING)
		stop()
		deposit(t, next.fixture, "later", 1)
		urdrtest.Settle(t, next.app)
		next.wantNotes(t, "ledger bad", "ledger later", "mail bad", "mail later")
		old.wantNotes(t, "ledger good", "mail good")
	})
}

// A handler goes to another Action while the rest of its work fails. Its send
// was decided, and the new owner neither repeats nor loses it.
func TestASplitKeepsSends(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		dst := newFixture(t)
		dst.migrate(t)
		calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
		calls.calls.Store(1) // Loses no reply.
		old, next := open(nil), open(nil)
		pay := func(r *deployment, on *urdr.Action, rest error) {
			bank := trackedDeposit(r.app, calls)
			urdr.On(on, r.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
				d, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
				if err != nil {
					return err
				}
				if d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != a.Effect("credit") {
					t.Errorf("decision %v", d)
				}
				r.note("pay " + a.ID)
				return rest
			})
		}
		whole := urdr.NewAction(old.app, "accounts")
		pay(old, whole, errors.New("the rest failed"))
		urdr.On(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](old, "ledger"))
		old.migrate(t)
		stop := run(t, old.app)
		deposit(t, old.fixture, "source", 7)
		eventually(t, "the event is parked with its decision", func() bool { return whole.Err() != nil && len(old.notes()) > 0 })

		payments, ledger := urdr.NewAction(next.app, "payments"), urdr.NewAction(next.app, "accounts")
		pay(next, payments, nil)
		urdr.On(ledger, next.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](next, "ledger"))
		run(t, next.app)
		changeEmission(t, next.app, "split", ops.WithSplit(ledger, payments))
		stop()
		urdrtest.Settle(t, next.app)
		next.wantNotes(t, "ledger source", "pay source")
		if n := accountBalance(t, dst.cell, "target"); n != 7 || calls.calls.Load() != 2 || calls.lookups.Load() != 0 {
			t.Fatalf("balance %d after %d calls and %d lookups", n, calls.calls.Load()-1, calls.lookups.Load())
		}
	})
}

// A worker of the former release is still in its handler. The change waits for
// it, says so, and either goes on or gives the group back.
func TestReplaceWaitsForTheWorker(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, next := open(nil), open(nil)
		started, release := make(chan string), make(chan struct{})
		g := urdr.NewAction(old.app, "accounts")
		urdr.On(g, old.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			select {
			case started <- a.ID:
			case <-ctx.Done():
				return ctx.Err()
			}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			old.note(a.ID)
			return nil
		})
		now := urdr.NewAction(next.app, "accounts", urdr.WithHandlerVersion(2))
		urdr.On(now, next.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", noting[*testv1.Deposited](next, "deposit"))
		old.migrate(t)
		run(t, old.app)
		run(t, next.app)
		wait := func(id string) {
			t.Helper()
			select {
			case got := <-started:
				if got != id {
					t.Fatal("started", got, "want", id)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		slow := func(id string) {
			t.Helper()
			change, err := ops.BeginEmissionChange(ctx, next.app, id, ops.WithReplace(now))
			if err != nil {
				t.Fatal(err)
			}
			short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			if err := change.Complete(short); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "still has a grant") {
				t.Fatal("the change did not wait:", err)
			}
		}

		deposit(t, old.fixture, "a", 1)
		wait("a")
		slow("aborted")
		deposit(t, old.fixture, "b", 1) // Emission goes on.
		if err := ops.AbortEmissionChange(ctx, old.app, "aborted"); err != nil {
			t.Fatal(err)
		}
		release <- struct{}{}
		wait("b")
		slow("two")
		release <- struct{}{}
		changeEmission(t, next.app, "two", ops.WithReplace(now))
		deposit(t, old.fixture, "c", 1)
		urdrtest.Settle(t, next.app)
		old.wantNotes(t, "a", "b")
		next.wantNotes(t, "deposit c")
	})
}

// The rest of the options that no operation can carry out.
func TestReplaceRefusals(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, next := open(nil), open(nil)
		g := urdr.NewAction(old.app, "accounts")
		urdr.On(g, old.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", noting[*testv1.Deposited](old, "deposit"))
		urdr.On(g, old.accounts, (*testv1.AccountEvent).GetMoneyIn, "receipts", noting[*testv1.MoneyIn](old, "money"))
		old.migrate(t)
		less := urdr.NewAction(next.app, "accounts")
		urdr.On(less, next.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", noting[*testv1.Deposited](next, "deposit"))
		_, err := ops.BeginEmissionChange(ctx, next.app, "less", ops.WithReplace(less))
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(fmt.Sprint(err), "WithEndedProcessing") {
			t.Fatal(err)
		}
		_, err = ops.BeginEmissionChange(ctx, next.app, "other", ops.WithReplace(g))
		wantCode(t, err, connect.CodeInvalidArgument)
		changeEmission(t, next.app, "ended", ops.WithReplace(less), ops.WithEndedProcessing("accounts", "receipts", "account"))

		for what, misuse := range map[string]func(){
			"nothing":    func() { ops.WithReplace[*urdr.Action](nil) },
			"no new one": func() { ops.WithSplit(less) },
		} {
			func() {
				defer func() {
					if recover() == nil {
						t.Error("no panic for", what)
					}
				}()
				misuse()
			}()
		}
	})
}

// Another release takes the name of the Action that splits off after the
// operation began. No time helps then, so Complete gives the group back.
func TestSplitMeetsATakenName(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old, next, other := open(nil), open(nil), open(nil)
		whole := urdr.NewAction(old.app, "accounts")
		urdr.On(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "mail", noting[*testv1.Deposited](old, "mail"))
		urdr.On(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](old, "ledger"))
		old.migrate(t)
		mail, ledger := urdr.NewAction(next.app, "mail"), urdr.NewAction(next.app, "accounts")
		urdr.On(mail, next.accounts, (*testv1.AccountEvent).GetDeposited, "mail", noting[*testv1.Deposited](next, "mail"))
		urdr.On(ledger, next.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](next, "ledger"))
		change, err := ops.BeginEmissionChange(ctx, next.app, "split", ops.WithSplit(ledger, mail))
		if err != nil {
			t.Fatal(err)
		}
		taken := urdr.NewAction(other.app, "mail")
		urdr.On(taken, other.accounts, (*testv1.AccountEvent).GetDeposited, "other", noting[*testv1.Deposited](other, "other"))
		other.migrate(t)
		wantCode(t, change.Complete(ctx), connect.CodeFailedPrecondition)
		run(t, old.app)
		deposit(t, old.fixture, "a", 1)
		if err := whole.Await(ctx, deposit(t, old.fixture, "b", 1).Token); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the former group goes on", func() bool {
			return slices.Equal(old.notes(), []string{"ledger a", "ledger b", "mail a", "mail b"})
		})
	})
}

// A View keeps its data, so its batches go on after the last event that the
// former release has applied.
func TestReplaceView(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		old, next := open(nil), open(nil)
		amounts := func(r *deployment, opts ...urdr.GroupOption) *urdr.View {
			g := urdr.NewView(r.app, "amounts", opts...)
			urdr.Observe(g, r.accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				r.note(fmt.Sprint(d.Event.GetDeposited().GetAmount()))
				return nil
			})
			return g
		}
		amounts(old)
		now := amounts(next, urdr.WithHandlerVersion(2))
		old.migrate(t)
		run(t, old.app)
		run(t, next.app)
		deposit(t, old.fixture, "a", 1)
		urdrtest.Settle(t, old.app)
		changeEmission(t, next.app, "two", ops.WithReplace(now))
		deposit(t, old.fixture, "a", 2)
		urdrtest.Settle(t, next.app)
		old.wantNotes(t, "1")
		next.wantNotes(t, "2")
	})
}

func (c *forgetfulCell) FreezeGroups(ctx context.Context, r *v.FreezeGroupsRequest) (*v.FreezeGroupsResponse, error) {
	out, err := c.Cell.FreezeGroups(ctx, r)
	return forget(c, out, err)
}

func (c *forgetfulCell) MoveGroups(ctx context.Context, r *v.MoveGroupsRequest) (*v.MoveGroupsResponse, error) {
	out, err := c.Cell.MoveGroups(ctx, r)
	return forget(c, out, err)
}

// keepingCell loses the cleanup of steps, as a process that ends after an
// acknowledgement does.
type keepingCell struct {
	urdr.Cell
	keep atomic.Bool
}

func (c *keepingCell) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if c.keep.Load() && slices.ContainsFunc(r.GetChanges(), func(change *v.StateChange) bool {
		return change.GetDelete() && strings.HasPrefix(change.GetKey(), cellstate.ActionStepPrefix)
	}) {
		return nil, connect.NewError(connect.CodeUnavailable, "the process has ended")
	}
	return c.Cell.ApplyState(ctx, r)
}

// The steps of an Action belong to its processing ID. Whichever release gets the
// group removes those that the former owner has left, without a restart.
func TestReplaceCollectsSteps(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		release := func(version int) (*deployment, *keepingCell, *urdr.Action) {
			c := new(keepingCell)
			c.keep.Store(true)
			r := open(func(inner urdr.Cell) urdr.Cell { c.Cell = inner; return c })
			g := urdr.NewAction(r.app, "accounts", urdr.WithHandlerVersion(version))
			urdr.On(g, r.accounts, (*testv1.AccountEvent).GetDeposited, "deposits", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
				return urdr.Step(ctx, a, "mail", func(context.Context) error { r.note(a.ID); return nil })
			})
			return r, c, g
		}
		old, oldCell, former := release(1)
		next, nextCell, latter := release(2)
		steps := func() (n int) {
			t.Helper()
			for j := range old.cell.Shards() {
				if err := cellstate.Walk(t.Context(), old.cell, j, cellstate.ActionStepPrefix, func(*v.StateEntry) error { n++; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			return n
		}
		gone := func() bool { return steps() == 0 }
		old.migrate(t)
		run(t, old.app)
		run(t, next.app)
		eventually(t, "the new release stands by", func() bool { return latter.Err() != nil })
		deposit(t, old.fixture, "a", 1)
		urdrtest.Settle(t, old.app)
		old.wantNotes(t, "a")
		if n := steps(); n != 1 {
			t.Fatal("the former owner left", n, "steps")
		}
		nextCell.keep.Store(false)
		changeEmission(t, next.app, "two", ops.WithReplace(latter))
		eventually(t, "the new owner removes the step", gone)

		nextCell.keep.Store(true)
		deposit(t, next.fixture, "b", 1)
		urdrtest.Settle(t, next.app)
		next.wantNotes(t, "b")
		if n := steps(); n != 1 {
			t.Fatal("the new owner left", n, "steps")
		}
		oldCell.keep.Store(false)
		changeEmission(t, old.app, "back", ops.WithReplace(former))
		eventually(t, "the former owner removes the step", gone)
	})
}
