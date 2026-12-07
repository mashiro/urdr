package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/sqlite/sqlitetest"
	"github.com/mashiro/urdr/urdrtest"
)

// The tests in this file are of what an application does on SQLite only:
// they need an application, so they are here, and not in store/sqlite.

// newSQLiteFixture is newFixture on a SQLite database in a file of the
// test's own.
func newSQLiteFixture(t *testing.T) *fixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "urdr.db")
	first := sqlitetest.Open(t, path)
	return newFixtureFor(first.DB(), func() store.Store { return sqlitetest.Open(t, path) })
}

// A SQLite database copied with VACUUM INTO while commands run is
// consistent: each command's events, its outcome and the inline
// projection's rows are all in the copy or none is, and the reactor's
// position is at an event in it. Restored, the application goes on from
// it: a command sent again with an id in the copy is replayed, and one
// whose id is not runs. PostgreSQL's and MySQL's backups are their own
// tools' (docs/OPERATIONS.md).
func TestASQLiteBackupMadeWhileCommandsRunIsConsistent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newSQLiteFixture(t)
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

// Migrate on a SQLite database with the earlier schema, which stored a
// rejection as its code and message, keeps the outcomes recorded in it,
// as it does on PostgreSQL (TestMigratePreservesRecordedCommandOutcomes).
func TestMigratePreservesRecordedCommandOutcomesOnSQLite(t *testing.T) {
	t.Parallel()
	f := newSQLiteFixture(t)
	f.migrate(t)
	ctx := t.Context()
	accepted := withID(openReq("1", "a@example.com"), "accepted")
	first, err := f.open.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	rejected := withID(openReq("1", "a@example.com"), "rejected")
	if _, err := f.open.Execute(ctx, rejected); err == nil {
		t.Fatal("want rejection")
	}
	for _, query := range []string{
		`ALTER TABLE urdr_commands DROP COLUMN rejection`,
		`ALTER TABLE urdr_commands ADD COLUMN code INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE urdr_commands ADD COLUMN message TEXT NOT NULL DEFAULT ''`,
		`UPDATE urdr_commands SET code = 9, message = 'already open' WHERE key = 'app/rejected'`,
	} {
		if _, err := f.db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := f.app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	again, err := f.open.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != first.Version || again.Position != first.Position || again.State != first.State {
		t.Errorf("repeat = %+v, want %+v", again, first)
	}
	_, err = f.open.Execute(ctx, rejected)
	if err == nil || !strings.Contains(err.Error(), "already open") {
		t.Fatalf("error = %v", err)
	}
}

// On SQLite, a command run in another command's transaction (from
// ExecuteWith's function) appends in it, and when that transaction rolls
// back, so do its events. The app keeps no events read or appended in a
// transaction that has not committed: a later command decides on what
// the database holds, not on the events that were rolled back.
func TestEventsRolledBackWithTheirTransactionAreNotKeptOnSQLite(t *testing.T) {
	t.Parallel()
	f := newSQLiteFixture(t)
	f.migrate(t)
	ctx := t.Context()
	failed := errors.New("failed")
	_, err := f.deposit.ExecuteWith(ctx, depositReq("a", 1), func(ctx context.Context, _ *sql.Tx, _ urdr.Result[Account]) error {
		if _, err := f.deposit.Execute(ctx, depositReq("b", 100)); err != nil {
			t.Fatal(err)
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("ExecuteWith = %v, want %v", err, failed)
	}
	// Another process appends the stream's first event, as the
	// rolled-back one was.
	if _, err := f.anotherProcess().deposit.Execute(ctx, depositReq("b", 5)); err != nil {
		t.Fatal(err)
	}
	_, err = f.withdraw.Execute(ctx, withdrawReq("b", 50))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("withdrawing 50 of 5 = %v, want FailedPrecondition", err)
	}
	res := deposit(t, f, "b", 1)
	if res.Version != 2 || res.State.Balance != 6 {
		t.Errorf("after the deposits: version %d, balance %d; want 2 and 6", res.Version, res.State.Balance)
	}
}
