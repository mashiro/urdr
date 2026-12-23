package urdr_test

import (
	"context"
	"errors"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func (f *fixture) unluckyProject(ctx context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
	if e.Event.GetDeposited().GetAmount() == 13 {
		return errors.New("unlucky")
	}
	return ledgerWriter(f.db)(ctx, e)
}

// unluckyLedger installs an observer that cannot apply a deposit of 13. It starts
// no worker.
func (f *fixture) unluckyLedger(t *testing.T) *urdr.Reactor {
	t.Helper()
	ledger := urdr.NewReactor(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, f.unluckyProject)
	f.migrate(t, ledgerTable)
	return ledger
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
