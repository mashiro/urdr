package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// unlucky is a ledger observer that cannot apply a deposit of 13 until
// fixed.
type unlucky struct {
	db    *pgxpool.Pool
	fixed atomic.Bool
}

func (u *unlucky) project(ctx context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
	if !u.fixed.Load() && e.Event.GetDeposited().GetAmount() == 13 {
		return errors.New("unlucky")
	}
	return ledgerWriter(u.db)(ctx, e)
}

// unluckyLedger installs the failing observer without starting workers.
func (f *fixture) unluckyLedger(t *testing.T) (*urdr.Reactor, *unlucky) {
	t.Helper()
	u := &unlucky{db: f.db}
	ledger := urdr.NewReactor(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, u.project)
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
