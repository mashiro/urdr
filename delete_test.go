package urdr_test

import (
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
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

	if history, err := f.accounts.History(ctx, "1", 0, 0); err != nil || len(history) != 0 {
		t.Errorf("history = %v, %v; want none", history, err)
	}
	_, err := f.deposit.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
	// Other streams are untouched.
	if history, _ := f.accounts.History(ctx, "2", 0, 0); len(history) != 1 {
		t.Errorf("account 2's history = %v, want its deposit", history)
	}
	var snapshots int
	if err := f.db.QueryRow(`SELECT count(*) FROM urdr_snapshots WHERE stream_id = '1'`).Scan(&snapshots); err != nil {
		t.Fatal(err)
	}
	if snapshots != 0 {
		t.Errorf("snapshots = %d, want none", snapshots)
	}
}
