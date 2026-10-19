package urdr_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/sqlite/sqlitetest"
	"github.com/mashiro/urdr/urdrtest"
)

// A SQLite database copied with VACUUM INTO while commands run is
// consistent: each command's events, its outcome and the inline
// projection's rows are all in the copy or none is, and the reactor's
// position is at an event in it. Restored, the application goes on from
// it: a command sent again with an id in the copy is replayed, and one
// whose id is not runs.
func TestASQLiteBackupMadeWhileCommandsRunIsConsistent(t *testing.T) {
	if os.Getenv("URDR_TEST_STORE") != "sqlite" {
		t.Skip("PostgreSQL's backups are its own tools' (docs/OPERATIONS.md)")
	}
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	urdr.React(urdr.NewReactor(f.app, "mailer"), f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	f.migrate(t)
	urdrtest.Run(t, f.app)

	const workers, each = 4, 50
	req := func(w, i int) *testv1.DepositRequest {
		return withID(depositReq(fmt.Sprint("acct-", w), int64(i+1)), fmt.Sprintf("d-%d-%d", w, i))
	}
	backup := filepath.Join(t.TempDir(), "backup.db")
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				if _, err := f.deposit.Execute(ctx, req(w, i)); err != nil {
					t.Error(err)
					return
				}
				if w == 0 && i == each/2 {
					if _, err := f.db.ExecContext(ctx, `VACUUM INTO '`+backup+`'`); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()

	restored := sqlitetest.Open(t, backup)
	db := restored.DB()
	var events, outcomes, mismatched, reactorAhead int
	if err := db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM urdr_events),
		(SELECT count(*) FROM urdr_commands),
		(SELECT count(*) FROM urdr_commands c WHERE NOT EXISTS (SELECT 1 FROM urdr_events e WHERE e.position = c.position)),
		(SELECT count(*) FROM urdr_projections WHERE position > (SELECT coalesce(max(position), 0) FROM urdr_events))`).
		Scan(&events, &outcomes, &mismatched, &reactorAhead); err != nil {
		t.Fatal(err)
	}
	if events == 0 || events != outcomes || mismatched != 0 || reactorAhead != 0 {
		t.Fatalf("the copy holds %d events, %d outcomes, %d outcomes without their events, %d positions past its events",
			events, outcomes, mismatched, reactorAhead)
	}
	// The inline projection matches the events in the copy.
	var sum, balances int64
	if err := db.QueryRowContext(ctx, `SELECT (SELECT coalesce(sum(balance), 0) FROM balances)`).Scan(&balances); err != nil {
		t.Fatal(err)
	}
	app := urdr.New(restored)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.On(urdr.NewInline(app, "balances"), accounts, projectBalances)
	urdr.React(urdr.NewReactor(app, "mailer"), accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId))
	for w := range workers {
		state, _, err := accounts.StateAt(ctx, fmt.Sprint("acct-", w), 0)
		if err != nil {
			t.Fatal(err)
		}
		sum += state.Balance
	}
	if sum != balances {
		t.Fatalf("the events in the copy make %d, the balances %d", sum, balances)
	}

	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	for w := range workers {
		for i := range each {
			if _, err := deposit.Execute(ctx, req(w, i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	urdrtest.Settle(t, app)
	if err := db.QueryRowContext(ctx, `SELECT count(*), (SELECT coalesce(sum(balance), 0) FROM balances) FROM urdr_events`).Scan(&events, &balances); err != nil {
		t.Fatal(err)
	}
	if want := int64(workers * each * (each + 1) / 2); events != workers*each || balances != want {
		t.Errorf("after sending every command again: %d events, balances %d; want %d, %d", events, balances, workers*each, want)
	}
}
