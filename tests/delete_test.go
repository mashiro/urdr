package urdr_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
	if err := ledger.Await(ctx, last.Position); err != nil {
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
	if err := f.db.QueryRow(`SELECT count(*) FROM urdr_snapshots WHERE stream_id = '1'`).Scan(&snapshots); err != nil {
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
	eventually(t, "the reactor passes the event", func() bool { return passed(t, f.db, "skipper", res.Position) })
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	if err := skipper.Retry(ctx, res.Position); err != nil {
		t.Fatalf("Retry = %v, want the entry cleared", err)
	}
	if skipped, err := skipper.Skipped(ctx); err != nil || len(skipped) != 0 {
		t.Errorf("skipped = %v, %v; want none", skipped, err)
	}
}
