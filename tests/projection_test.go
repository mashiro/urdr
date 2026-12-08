package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

const emailsTable = `CREATE TABLE emails (email text PRIMARY KEY, account_id text NOT NULL)`

// projectEmails keeps account emails unique across streams.
func projectEmails(_ context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
		w.Exec(`INSERT INTO emails (email, account_id) VALUES ($1, $2)`, e.Event.GetOpened().GetEmail(), e.ID)
	case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case,
		testv1.AccountEvent_MoneyIn_case:
	}
	return nil
}

const ledgerTable = `CREATE TABLE ledger (
	position bigint PRIMARY KEY,
	account_id text NOT NULL,
	version bigint NOT NULL,
	amount bigint NOT NULL,
	recorded_at timestamptz NOT NULL
)`

// projectLedger records every movement; its primary key makes a repeated
// event an error.
func projectLedger(_ context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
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
	w.Exec(`INSERT INTO ledger (position, account_id, version, amount, recorded_at) VALUES ($1, $2, $3, $4, $5)`,
		e.Position, e.ID, e.Version, amount, e.RecordedAt)
	return nil
}

func ledgerRows(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM ledger`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// run runs the app's background work until the test ends.
func run(t *testing.T, app *urdr.App, opts ...urdr.RunOption) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		app.Run(ctx, opts...)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func awaitCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestInlineProjectionIsCurrentWhenTheCommandReturns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "emails"), f.accounts, projectEmails)
	f.migrate(t, emailsTable)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := f.db.QueryRow(`SELECT account_id FROM emails WHERE email = 'a@example.com'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id != "1" {
		t.Errorf("account = %q, want 1", id)
	}
}

func TestInlineUniqueViolationIsAlreadyExists(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "emails"), f.accounts, projectEmails)
	f.migrate(t, emailsTable)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	_, err := f.open.Execute(ctx, withID(openReq("2", "a@example.com"), "k2"))
	wantCode(t, err, connect.CodeAlreadyExists)
	if got := countEvents(t, f.db); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
	// The collision is the command's result, so a repeat gets it too.
	if _, err := f.db.Exec(`DELETE FROM emails`); err != nil {
		t.Fatal(err)
	}
	_, err = f.open.Execute(ctx, withID(openReq("2", "a@example.com"), "k2"))
	wantCode(t, err, connect.CodeAlreadyExists)
}

func TestFailingInlineProjectionFailsTheCommand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "broken"), f.accounts,
		func(context.Context, *urdr.Writes, urdr.Envelope[*testv1.AccountEvent]) error {
			return errors.New("broken")
		})
	f.migrate(t)

	_, err := f.deposit.Execute(ctx, depositReq("1", 10))
	wantCode(t, err, connect.CodeInternal)
	if got := countEvents(t, f.db); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
}

func TestAFailingStatementOfAnInlineProjectionFailsTheCommand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "broken"), f.accounts, func(_ context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
		w.Exec(`INSERT INTO no_such_table (account_id) VALUES ($1)`, e.ID)
		return nil
	})
	f.migrate(t)

	_, err := f.deposit.Execute(ctx, withID(depositReq("1", 10), "k1"))
	wantCode(t, err, connect.CodeInternal)
	if cause := errors.Unwrap(err); cause == nil || !strings.Contains(cause.Error(), "projection broken at ") {
		t.Errorf("the failure's cause = %v, want one naming the projection and the event", cause)
	}
	if got := countEvents(t, f.db); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
}

// A projection's OnTx handler runs after the handlers registered before
// it, and reads what their statements wrote.
func TestOnTxReadsWhatTheHandlersBeforeItWrote(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ledger := urdr.NewInline(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	var counts []int
	urdr.OnTx(ledger, f.accounts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		var n int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM ledger WHERE account_id = $1`, e.ID).Scan(&n); err != nil {
			return err
		}
		counts = append(counts, n)
		return nil
	})
	f.migrate(t, ledgerTable)

	deposits(t, f, 1, 2)
	if !slices.Equal(counts, []int{1, 2}) {
		t.Errorf("OnTx saw %v ledger rows, want 1 then 2", counts)
	}
}

func TestBackgroundProjectionCatchesUpAndAwaitWaitsForIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)
	run(t, f.app)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	res, err := f.withdraw.Execute(ctx, withdrawReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), res.Position); err != nil {
		t.Fatal(err)
	}
	var sum, version int64
	var recordedAt anyTime
	if err := f.db.QueryRow(`SELECT sum(amount), max(version) FROM ledger WHERE account_id = '1'`).Scan(&sum, &version); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(`SELECT recorded_at FROM ledger WHERE account_id = '1' AND version = 2`).Scan(&recordedAt); err != nil {
		t.Fatal(err)
	}
	if sum != 7 || version != 2 || time.Since(recordedAt.Time) > time.Minute {
		t.Errorf("ledger: sum %d, version %d, recorded at %v", sum, version, recordedAt)
	}
}

func TestAwaitWithoutAPositionReturnsAtOnce(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	f.migrate(t)

	if err := ledger.Await(awaitCtx(t), 0); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ledger.Await(awaitCtx(t), 99), connect.CodeInvalidArgument)
}

func TestBackgroundProjectionPassesEventsItDoesNotHandle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	idle := urdr.NewBackground(f.app, "idle")
	f.migrate(t)
	run(t, f.app)

	res, err := f.deposit.Execute(ctx, depositReq("1", 10))
	if err != nil {
		t.Fatal(err)
	}
	if err := idle.Await(awaitCtx(t), res.Position); err != nil {
		t.Fatal(err)
	}
}

func TestBackgroundProjectionStopsOnAnEventItCannotApply(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			return errors.New("unlucky")
		}
		return projectLedger(ctx, w, e)
	})
	f.migrate(t, ledgerTable)

	// Stored before the projection runs, so they come in one batch: the
	// failing event rolls the batch back, and the one before it is applied
	// on its own.
	var positions []uint64
	for _, amount := range []int64{1, 13, 2, 3} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		positions = append(positions, res.Position)
	}
	run(t, f.app)
	err := ledger.Await(awaitCtx(t), positions[3])
	wantCode(t, err, connect.CodeInternal)
	if ledger.Err() == nil {
		t.Error("Err() = nil, want the projection's error")
	}
	// Nothing after the failing event was applied.
	if got := ledgerRows(t, f.db); got != 1 {
		t.Errorf("ledger rows = %d, want 1", got)
	}
	var position uint64
	if err := f.db.QueryRow(`SELECT position FROM urdr_projections WHERE name = 'ledger'`).Scan(&position); err != nil {
		t.Fatal(err)
	}
	if position != positions[0] {
		t.Errorf("the projection stopped at %d, want %d", position, positions[0])
	}
}

// A background projection whose handlers all queue their statements has
// a round's statements sent with its position: a statement that fails
// rolls back the round, those of the events before it too, and the
// projection then applies the events before the event that queued it
// and stops on that one, naming it.
func TestBackgroundProjectionStopsOnTheEventWhoseStatementFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			w.Exec(`INSERT INTO no_such_table (account_id) VALUES ($1)`, e.ID)
			return nil
		}
		return projectLedger(ctx, w, e)
	})
	f.migrate(t, ledgerTable)

	var positions []uint64
	for _, amount := range []int64{1, 2, 13, 3} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		positions = append(positions, res.Position)
	}
	f.readable(t, 4)
	run(t, f.app)
	err := ledger.Await(awaitCtx(t), positions[3])
	wantCode(t, err, connect.CodeInternal)
	if err := ledger.Err(); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("projection ledger at position %d ", positions[2])) {
		t.Errorf("Err() = %v, want the error naming the projection and the event whose statement failed", err)
	}
	if got := ledgerRows(t, f.db); got != 2 {
		t.Errorf("ledger rows = %d, want the 2 before the failing event", got)
	}
	var position uint64
	if err := f.db.QueryRow(`SELECT position FROM urdr_projections WHERE name = 'ledger'`).Scan(&position); err != nil {
		t.Fatal(err)
	}
	if position != positions[1] {
		t.Errorf("the projection stopped at %d, want %d", position, positions[1])
	}
}

func TestBackgroundProjectionResumesWhereItStopped(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)

	first, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		f.app.Run(first)
		close(done)
	}()
	res, err := f.deposit.Execute(ctx, depositReq("1", 10))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), res.Position); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done

	// A new process continues from the recorded position; the ledger's
	// primary key would stop it on a repeated event.
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	again := urdr.NewBackground(app, "ledger")
	urdr.On(again, accounts, projectLedger)
	run(t, app)
	res, err = deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Await(awaitCtx(t), res.Position); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 2 {
		t.Errorf("ledger rows = %d, want 2", got)
	}
}

func TestTwoProcessesShareABackgroundProjection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)

	other := urdr.New(f.another())
	urdr.On(urdr.NewBackground(other, "ledger"), urdr.NewStream[Account, *testv1.AccountEvent](other, "account"), projectLedger)
	run(t, f.app)
	run(t, other)

	const n = 20
	var wg sync.WaitGroup
	positions := make(chan urdr.Result[Account], n)
	for i := range n {
		wg.Go(func() {
			res, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i), 1))
			if err != nil {
				t.Error(err)
				return
			}
			positions <- res
		})
	}
	wg.Wait()
	close(positions)
	for res := range positions {
		if err := ledger.Await(awaitCtx(t), res.Position); err != nil {
			t.Fatal(err)
		}
	}
	if got := ledgerRows(t, f.db); got != n {
		t.Errorf("ledger rows = %d, want %d", got, n)
	}
}

// anyTime scans a time a driver returns as a time.Time or as text (SQLite).
type anyTime struct{ time.Time }

func (t *anyTime) Scan(v any) error {
	switch v := v.(type) {
	case time.Time:
		t.Time = v
		return nil
	case string:
		var err error
		t.Time, err = time.Parse("2006-01-02 15:04:05.999999999 -0700 MST", v)
		return err
	}
	return fmt.Errorf("cannot scan %T as a time", v)
}

func TestOnEventAppliesOnlyItsEvent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	emails := urdr.NewInline(f.app, "emails")
	urdr.OnEvent(emails, f.accounts, (*testv1.AccountEvent).GetOpened,
		func(_ context.Context, w *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent], opened *testv1.Opened) error {
			w.Exec(`INSERT INTO emails (email, account_id) VALUES ($1, $2)`, opened.GetEmail(), e.ID)
			return nil
		})
	f.migrate(t, emailsTable)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	var n int
	var email string
	if err := f.db.QueryRow(`SELECT count(*), min(email) FROM emails WHERE account_id = '1'`).Scan(&n, &email); err != nil {
		t.Fatal(err)
	}
	if n != 1 || email != "a@example.com" {
		t.Errorf("emails = %d (%q), want the opening's only", n, email)
	}
}
