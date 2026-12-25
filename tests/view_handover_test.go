package urdr_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// The handler that waits for a View moves to another Action of the next release
// while an event waits. The View then moves too, and still waits for that event.
func TestSplitMovesTheWaitForAView(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		b, sent := newBooks(t), &notices{keys: map[string]int{}}
		old := releaseOn(t, b, b, cell, sent, "v1", "v2")
		audit := func(context.Context, urdr.ActionContext, *testv1.MoneyIn) error { return nil }
		urdr.On(old.notices, old.accounts, (*testv1.AccountEvent).GetMoneyIn, "audit", audit)
		old.migrated(t)
		if err := ops.Pause(ctx, old.views["v1"]); err != nil {
			t.Fatal(err)
		}
		stop := run(t, old.app)
		old.put(t, "a", 5)
		waits := func(name string) bool { p := parked(t, cell, name); return len(p) == 1 && p[0].GetWaiting() }
		eventually(t, "the event waits", func() bool { return waits("notices") })

		next := newFixtureFor(nil, func() urdr.Cell { return cell })
		views := map[string]*urdr.TrackedView[pgx.Tx]{}
		for _, g := range []string{"v1", "v2"} {
			views[g] = urdr.NewTrackedView(next.app, "ledger", g, b)
			urdr.ProjectBatch(views[g], next.accounts, applyTo(g), movements()...)
		}
		rest, mails := urdr.NewAction(next.app, "notices"), urdr.NewAction(next.app, "mails")
		urdr.On(rest, next.accounts, (*testv1.AccountEvent).GetMoneyIn, "audit", audit)
		urdr.On(mails, next.accounts, (*testv1.AccountEvent).GetDeposited, "deposit-notice", func(_ context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			sent.send(a.Effect("notice"))
			return nil
		}, urdr.WithPublicView(views["v1"], views["v2"]))
		run(t, next.app)
		eventually(t, "the new release stands by", func() bool { return mails.Err() != nil && rest.Err() != nil })
		changeEmission(t, next.app, "split", ops.WithSplit(rest, mails))
		eventually(t, "the event waits in the new Action", func() bool { return waits("mails") && len(parked(t, cell, "notices")) == 0 })
		old.wantSent(t, 0)
		out, err := cell.ReadView(ctx, v.ReadViewRequest_builder{View: "ledger"}.Build())
		if got := out.GetState().GetDependents(); err != nil || len(got) != 1 || got[0] != "mails" {
			t.Fatalf("the dependents are %v, %v", got, err)
		}
		stop()

		op, err := ops.BeginSwitch(ctx, views["v2"], "switch")
		if err != nil {
			t.Fatal(err)
		}
		if err := ops.Resume(ctx, views["v1"]); err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx, sameTotals); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		old.wantSent(t, 1)
	})
}
