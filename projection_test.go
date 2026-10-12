package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/postgres"
)

const emailsTable = `CREATE TABLE emails (email text PRIMARY KEY, account_id text NOT NULL)`

// projectEmails keeps account emails unique across streams.
func projectEmails(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
		_, err := tx.ExecContext(ctx, `INSERT INTO emails (email, account_id) VALUES ($1, $2)`,
			e.Event.GetOpened().GetEmail(), e.ID)
		return err
	case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case:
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
func projectLedger(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	var amount int64
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Deposited_case:
		amount = e.Event.GetDeposited().GetAmount()
	case testv1.AccountEvent_Withdrawn_case:
		amount = -e.Event.GetWithdrawn().GetAmount()
	case testv1.AccountEvent_Opened_case:
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO ledger (position, account_id, version, amount, recorded_at) VALUES ($1, $2, $3, $4, $5)`,
		e.Position, e.ID, e.Version, amount, e.RecordedAt)
	return err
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
func run(t *testing.T, app *urdr.App) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// after is a query request asking to read the command's position.
func after(res *connect.Response[urdrv1.CommandResult]) *connect.Request[struct{}] {
	req := connect.NewRequest(&struct{}{})
	req.Header().Set("Urdr-Position", strconv.FormatUint(res.Msg.GetPosition(), 10))
	return req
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

	if _, err := f.open.Handle(ctx, connect.NewRequest(openReq("1", "a@example.com"))); err != nil {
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

	if _, err := f.open.Handle(ctx, connect.NewRequest(openReq("1", "a@example.com"))); err != nil {
		t.Fatal(err)
	}
	_, err := f.open.Handle(ctx, withKey(openReq("2", "a@example.com"), "k2"))
	wantCode(t, err, connect.CodeAlreadyExists)
	if got := countEvents(t, f.db); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
	// The collision is the command's result, so a repeat gets it too.
	if _, err := f.db.Exec(`DELETE FROM emails`); err != nil {
		t.Fatal(err)
	}
	_, err = f.open.Handle(ctx, withKey(openReq("2", "a@example.com"), "k2"))
	wantCode(t, err, connect.CodeAlreadyExists)
}

func TestFailingInlineProjectionFailsTheCommand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "broken"), f.accounts,
		func(context.Context, *sql.Tx, urdr.Envelope[*testv1.AccountEvent]) error { return errors.New("broken") })
	f.migrate(t)

	_, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 10)))
	wantCode(t, err, connect.CodeInternal)
	if got := countEvents(t, f.db); got != 0 {
		t.Errorf("events = %d, want 0", got)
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

	if _, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 10))); err != nil {
		t.Fatal(err)
	}
	res, err := f.withdraw.Handle(ctx, connect.NewRequest(withdrawReq("1", 3)))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), after(res)); err != nil {
		t.Fatal(err)
	}
	var sum, version int64
	var recordedAt time.Time
	if err := f.db.QueryRow(`SELECT sum(amount), max(version), max(recorded_at) FROM ledger WHERE account_id = '1'`).Scan(&sum, &version, &recordedAt); err != nil {
		t.Fatal(err)
	}
	if sum != 7 || version != 2 || time.Since(recordedAt) > time.Minute {
		t.Errorf("ledger: sum %d, version %d, recorded at %v", sum, version, recordedAt)
	}
}

func TestAwaitWithoutAPositionReturnsAtOnce(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	f.migrate(t)

	if err := ledger.Await(awaitCtx(t), connect.NewRequest(&struct{}{})); err != nil {
		t.Fatal(err)
	}
	bad := connect.NewRequest(&struct{}{})
	bad.Header().Set("Urdr-Position", "x")
	wantCode(t, ledger.Await(awaitCtx(t), bad), connect.CodeInvalidArgument)
}

func TestBackgroundProjectionPassesEventsItDoesNotHandle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	idle := urdr.NewBackground(f.app, "idle")
	f.migrate(t)
	run(t, f.app)

	res, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 10)))
	if err != nil {
		t.Fatal(err)
	}
	if err := idle.Await(awaitCtx(t), after(res)); err != nil {
		t.Fatal(err)
	}
}

func TestBackgroundProjectionStopsOnAnEventItCannotApply(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			return errors.New("unlucky")
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)
	run(t, f.app)

	for _, amount := range []int64{1, 13, 2} {
		if _, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", amount))); err != nil {
			t.Fatal(err)
		}
	}
	res, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 3)))
	if err != nil {
		t.Fatal(err)
	}
	err = ledger.Await(awaitCtx(t), after(res))
	wantCode(t, err, connect.CodeInternal)
	if ledger.Err() == nil {
		t.Error("Err() = nil, want the projection's error")
	}
	// Nothing after the failing event was applied.
	if got := ledgerRows(t, f.db); got != 1 {
		t.Errorf("ledger rows = %d, want 1", got)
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
	done := make(chan error, 1)
	go func() { done <- f.app.Run(first) }()
	res, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 10)))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), after(res)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	// A new process continues from the recorded position; the ledger's
	// primary key would stop it on a repeated event.
	app := urdr.New(postgres.New(f.db))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	again := urdr.NewBackground(app, "ledger")
	urdr.On(again, accounts, projectLedger)
	run(t, app)
	res, err = deposit.Handle(ctx, connect.NewRequest(depositReq("1", 5)))
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Await(awaitCtx(t), after(res)); err != nil {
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

	other := urdr.New(postgres.New(f.db))
	urdr.On(urdr.NewBackground(other, "ledger"), urdr.NewStream[Account, *testv1.AccountEvent](other, "account"), projectLedger)
	run(t, f.app)
	run(t, other)

	const n = 20
	var wg sync.WaitGroup
	positions := make(chan *connect.Response[urdrv1.CommandResult], n)
	for i := range n {
		wg.Go(func() {
			res, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq(strconv.Itoa(i), 1)))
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
		if err := ledger.Await(awaitCtx(t), after(res)); err != nil {
			t.Fatal(err)
		}
	}
	if got := ledgerRows(t, f.db); got != n {
		t.Errorf("ledger rows = %d, want %d", got, n)
	}
}
