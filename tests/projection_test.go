package urdr_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

const ledgerTable = `CREATE TABLE ledger (
	event_key text PRIMARY KEY,
	account_id text NOT NULL,
	version bigint NOT NULL,
	amount bigint NOT NULL,
	recorded_at timestamptz NOT NULL
)`

// projectLedger records every movement; its primary key makes a repeated
// event an error.
func ledgerWriter(db *pgxpool.Pool) func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error {
	return func(ctx context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
		var amount int64
		switch e.Event.WhichEvent() {
		case testv1.AccountEvent_Deposited_case:
			amount = e.Event.GetDeposited().GetAmount()
		case testv1.AccountEvent_Withdrawn_case:
			amount = -e.Event.GetWithdrawn().GetAmount()
		case testv1.AccountEvent_MoneyIn_case:
			amount = e.Event.GetMoneyIn().GetCents() / 100
		case testv1.AccountEvent_Opened_case:
			return nil
		}
		_, err := db.Exec(ctx, `INSERT INTO ledger (event_key, account_id, version, amount, recorded_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, e.Position, e.ID, e.Version, amount, e.RecordedAt)
		return err
	}
}

func ledgerRows(t *testing.T, db *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := db.QueryRow(t.Context(), `SELECT count(*) FROM ledger`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// run runs the app's background work until the test ends or stop is called.
func run(t *testing.T, app *urdr.App, opts ...urdr.RunOption) (stop func()) {
	t.Helper()
	return runContext(context.Background(), t, app, opts...)
}

// runContext returns a function that waits for the background work to stop
// so the next process can start from the positions it left behind.
func runContext(ctx context.Context, t *testing.T, app *urdr.App, opts ...urdr.RunOption) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		app.Run(ctx, opts...)
		close(done)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func awaitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}
