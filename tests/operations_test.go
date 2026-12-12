package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

func resetLedger(ctx context.Context, tx store.Tx) error {
	return tx.Exec(ctx, `DELETE FROM ledger`)
}

// unlucky is a ledger projection that cannot apply a deposit of 13 until
// fixed.
type unlucky struct{ fixed atomic.Bool }

func (u *unlucky) project(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	if !u.fixed.Load() && e.Event.GetDeposited().GetAmount() == 13 {
		return errors.New("unlucky")
	}
	return projectLedger(ctx, tx, e)
}

// unluckyLedger installs the failing projection without starting workers.
func (f *fixture) unluckyLedger(t *testing.T, opts ...urdr.ProjectionOption) (*urdr.Background, *unlucky) {
	t.Helper()
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", opts...)
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	return ledger, u
}

// deposits deposits the amounts into account 1, returning the last result.
func deposits(t *testing.T, f *fixture, amounts ...int64) urdr.Result[Account] {
	t.Helper()
	var last urdr.Result[Account]
	for _, amount := range amounts {
		res, err := f.deposit.Execute(context.Background(), depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		last = res
	}
	return last
}

func TestAStoppedProjectionResumes(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ledger, u := f.unluckyLedger(t)
	run(t, f.app)

	wantCode(t, ledger.Resume(awaitCtx(t)), connect.CodeFailedPrecondition) // not stopped
	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	if err := ledger.Resume(awaitCtx(t)); err != nil { // not fixed yet: it stops again
		t.Fatal(err)
	}
	eventually(t, "the projection stops again", func() bool { return ledger.Err() != nil })

	u.fixed.Store(true)
	if err := ledger.Resume(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), last.Token); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d, want 3", got)
	}
}

func TestAProjectionSkipsTheEventItStoppedOnAndRetriesItLater(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger, u := f.unluckyLedger(t)
	run(t, f.app)

	wantCode(t, ledger.SkipFailed(ctx), connect.CodeFailedPrecondition) // not stopped
	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	if err := ledger.SkipFailed(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	skipped, err := ledger.Skipped(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || skipped[0].Error == "" {
		t.Fatalf("skipped = %v, want the event of 13", skipped)
	}
	if got := ledgerRows(t, f.db); got != 2 {
		t.Errorf("ledger rows = %d, want 2 without the skipped one", got)
	}

	wantCode(t, ledger.Retry(ctx, skipped[0].Key), connect.CodeFailedPrecondition) // still failing
	u.fixed.Store(true)
	if err := ledger.Retry(ctx, skipped[0].Key); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d after the retry, want 3", got)
	}
	wantCode(t, ledger.Retry(ctx, skipped[0].Key), connect.CodeNotFound)
	if skipped, _ := ledger.Skipped(ctx); len(skipped) != 0 {
		t.Errorf("skipped = %v after the retry, want none", skipped)
	}
}

func TestABackgroundProjectionRebuilds(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var doubled atomic.Bool
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if doubled.Load() {
			e.Event = testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 2 * e.Event.GetDeposited().GetAmount()}.Build()}.Build()
		}
		return projectLedger(ctx, tx, e)
	})
	without := urdr.NewBackground(f.app, "without")
	f.migrate(t, ledgerTable)
	run(t, f.app)

	last := deposits(t, f, 1, 2)
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	doubled.Store(true)
	if err := ledger.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	var sum int64
	if err := f.db.QueryRow(ctx, `SELECT sum(amount) FROM ledger`).Scan(&sum); err != nil {
		t.Fatal(err)
	}
	if sum != 6 {
		t.Errorf("the rebuilt ledger sums to %d, want 6", sum)
	}

	wantCode(t, without.Rebuild(ctx), connect.CodeFailedPrecondition)
}

func TestAnInlineProjectionRebuilds(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var doubled atomic.Bool
	ledger := urdr.NewInline(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if doubled.Load() {
			e.Event = testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 2 * e.Event.GetDeposited().GetAmount()}.Build()}.Build()
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)

	deposits(t, f, 1, 2)
	doubled.Store(true)
	if err := ledger.Rebuild(ctx); err != nil {
		t.Fatal(err)
	}
	var sum int64
	if err := f.db.QueryRow(ctx, `SELECT sum(amount) FROM ledger`).Scan(&sum); err != nil {
		t.Fatal(err)
	}
	if sum != 6 {
		t.Errorf("the rebuilt ledger sums to %d, want 6", sum)
	}
	// Other inline projections are left alone.
	if got := f.balance(t, "1"); got != 3 {
		t.Errorf("balance = %d, want 3", got)
	}
}

func TestAReactorRetriesAnEventItSkipped(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var fixed atomic.Bool
	bonus := urdr.NewReactor(f.app, "bonus")
	urdr.React(bonus, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if _, _, err := f.deposit.Send(ctx, r, depositReq(r.ID, 100)); err != nil {
				return err
			}
			if !fixed.Load() {
				return urdr.Skip(errors.New("mail server gone"))
			}
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case,
			testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	opened, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	openedKey, err := store.ParseEventKey(opened.Token)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor skips the opening", func() bool {
		skipped, err := bonus.Skipped(ctx)
		return err == nil && len(skipped) == 1 && skipped[0].Key == openedKey
	})
	if err := bonus.Retry(ctx, openedKey); err != nil {
		t.Fatal(err) // skipped again: not an error, the new reason is recorded
	}
	if skipped, _ := bonus.Skipped(ctx); len(skipped) != 1 {
		t.Fatalf("skipped = %v, want the opening still", skipped)
	}
	fixed.Store(true)
	if err := bonus.Retry(ctx, openedKey); err != nil {
		t.Fatal(err)
	}
	if skipped, _ := bonus.Skipped(ctx); len(skipped) != 0 {
		t.Errorf("skipped = %v, want none", skipped)
	}
	// The bonus deposit kept its id across the retries.
	if got := f.balance(t, "1"); got != 100 {
		t.Errorf("balance = %d, want one bonus of 100", got)
	}
}
