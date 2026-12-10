package urdr_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

func TestADeletedStreamIsGoneForGood(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.accounts.SnapshotEvery(1, "account-v1")
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)

	last := deposits(t, f, 1, 2)
	if _, err := f.deposit.Execute(ctx, depositReq("2", 5)); err != nil {
		t.Fatal(err)
	}
	// The ledger has not seen the events yet.
	wantCode(t, f.accounts.Delete(ctx, "1"), connect.CodeFailedPrecondition)
	run(t, f.app)
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}

	if history, err := f.accounts.History(ctx, "1", 0, 0); err != nil || len(history.Events) != 0 {
		t.Errorf("history = %v, %v; want none", history.Events, err)
	}
	_, err := f.deposit.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
	// Other streams are untouched.
	if history, _ := f.accounts.History(ctx, "2", 0, 0); len(history.Events) != 1 {
		t.Errorf("account 2's history = %v, want its deposit", history.Events)
	}
	var snapshots int
	if err := f.db.QueryRow(ctx, `SELECT count(*) FROM urdr_snapshots WHERE stream_id = '1'`).Scan(&snapshots); err != nil {
		t.Fatal(err)
	}
	if snapshots != 0 {
		t.Errorf("snapshots = %d, want none", snapshots)
	}
}

// Retrying an event a reactor skipped, after its stream was deleted, clears
// the skipped entry: there is nothing left to react to.
func TestRetryingASkippedEventOfADeletedStreamClearsIt(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	skipper := urdr.NewReactor(f.app, "skipper")
	urdr.React(skipper, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return urdr.Skip(errors.New("unlucky"))
	})
	f.migrate(t)
	run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the event", func() bool { return passed(t, f.db, "skipper", res.Token) })
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	key, err := store.ParseEventKey(res.Token)
	if err != nil {
		t.Fatal(err)
	}
	if err := skipper.Retry(ctx, key); err != nil {
		t.Fatalf("Retry = %v, want the entry cleared", err)
	}
	if skipped, err := skipper.Skipped(ctx); err != nil || len(skipped) != 0 {
		t.Errorf("skipped = %v, %v; want none", skipped, err)
	}
}

// A command appending several events at once to a deleted stream is
// refused too, and one appending several to a live stream stores them in
// order.
func TestSeveralEventsAtOnceToADeletedStreamAreRefused(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	// An app of its own: the fixture's binds DepositRequest already.
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	twice := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId,
		func(_ Account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			deposited := testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build()}.Build()
			return []*testv1.AccountEvent{deposited, deposited}, nil
		})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := twice.Execute(ctx, depositReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 2 {
		t.Errorf("version = %d, want 2", res.Version)
	}
	history, err := accounts.History(ctx, "1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(history.Events) != 2 || history.Events[0].Version != 1 || history.Events[1].Version != 2 ||
		history.Events[0].Key().Shard != history.Events[1].Key().Shard || history.Events[0].Key().Seq >= history.Events[1].Key().Seq {
		t.Errorf("history = %v, want versions 1 and 2 in order", history.Events)
	}
	if err := accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	_, err = twice.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
}
