package urdr_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

const emailsTable = `CREATE TABLE emails (email text PRIMARY KEY, account_id text NOT NULL)`

// projectEmails keeps account emails unique across streams.
func projectEmails(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
		return tx.Exec(ctx, `INSERT INTO emails (email, account_id) VALUES ($1, $2)`,
			e.Event.GetOpened().GetEmail(), e.ID)
	case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case,
		testv1.AccountEvent_MoneyIn_case:
	}
	return nil
}

const ledgerTable = `CREATE TABLE ledger (
	event_key text PRIMARY KEY,
	account_id text NOT NULL,
	version bigint NOT NULL,
	amount bigint NOT NULL,
	recorded_at timestamptz NOT NULL
)`

// projectLedger records every movement; its primary key makes a repeated
// event an error.
func projectLedger(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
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
	return tx.Exec(ctx, `INSERT INTO ledger (event_key, account_id, version, amount, recorded_at) VALUES ($1, $2, $3, $4, $5)`,
		e.Key().String(), e.ID, e.Version, amount, e.RecordedAt)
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
	if err := f.db.QueryRow(ctx, `SELECT account_id FROM emails WHERE email = 'a@example.com'`).Scan(&id); err != nil {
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
	if _, err := f.db.Exec(ctx, `DELETE FROM emails`); err != nil {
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
		func(context.Context, store.Tx, urdr.Envelope[*testv1.AccountEvent]) error {
			return errors.New("broken")
		})
	f.migrate(t)

	_, err := f.deposit.Execute(ctx, depositReq("1", 10))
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

	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	res, err := f.withdraw.Execute(ctx, withdrawReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	var sum, version int64
	var recordedAt time.Time
	if err := f.db.QueryRow(ctx, `SELECT sum(amount), max(version) FROM ledger WHERE account_id = '1'`).Scan(&sum, &version); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow(ctx, `SELECT recorded_at FROM ledger WHERE account_id = '1' AND version = 2`).Scan(&recordedAt); err != nil {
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

	if err := ledger.Await(awaitCtx(t), ""); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ledger.Await(awaitCtx(t), "0:99"), connect.CodeInvalidArgument)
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
	if err := idle.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
}

func TestBackgroundProjectionStopsOnAnEventItCannotApply(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			return errors.New("unlucky")
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)

	// Stored before the projection runs, so they come in one batch on account 1's
	// shard: the failing event rolls the batch back, and the one before it is
	// applied on its own.
	var tokens []string
	for _, amount := range []int64{1, 13, 2, 3} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, res.Token)
	}
	run(t, f.app)
	err := ledger.Await(awaitCtx(t), tokens[3])
	wantCode(t, err, connect.CodeInternal)
	if ledger.Err() == nil {
		t.Error("Err() = nil, want the projection's error")
	}
	// Nothing after the failing event was applied.
	if got := ledgerRows(t, f.db); got != 1 {
		t.Errorf("ledger rows = %d, want 1", got)
	}
	wantKey, err := store.ParseEventKey(tokens[0])
	if err != nil {
		t.Fatal(err)
	}
	var seq uint64
	if err := f.db.QueryRow(ctx, `SELECT seq FROM urdr_followers WHERE name = 'ledger' AND shard = $1`, wantKey.Shard).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	if seq != wantKey.Seq {
		t.Errorf("the projection stopped at shard %d seq %d, want %d", wantKey.Shard, seq, wantKey.Seq)
	}
}

func TestBackgroundProjectionResumesWhereItStopped(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, projectLedger)
	f.migrate(t, ledgerTable)

	stop := run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 10))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	stop()

	// A new process continues from the recorded cursor; the ledger's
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
	if err := again.Await(awaitCtx(t), res.Token); err != nil {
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
	results := make(chan urdr.Result[Account], n)
	for i := range n {
		wg.Go(func() {
			res, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i), 1))
			if err != nil {
				t.Error(err)
				return
			}
			results <- res
		})
	}
	wg.Wait()
	close(results)
	for res := range results {
		if err := ledger.Await(awaitCtx(t), res.Token); err != nil {
			t.Fatal(err)
		}
	}
	if got := ledgerRows(t, f.db); got != n {
		t.Errorf("ledger rows = %d, want %d", got, n)
	}
}

func TestOnEventAppliesOnlyItsEvent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	emails := urdr.NewInline(f.app, "emails")
	urdr.OnEvent(emails, f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent], opened *testv1.Opened) error {
			return tx.Exec(ctx, `INSERT INTO emails (email, account_id) VALUES ($1, $2)`, opened.GetEmail(), e.ID)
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
	if err := f.db.QueryRow(ctx, `SELECT count(*), min(email) FROM emails WHERE account_id = '1'`).Scan(&n, &email); err != nil {
		t.Fatal(err)
	}
	if n != 1 || email != "a@example.com" {
		t.Errorf("emails = %d (%q), want the opening's only", n, email)
	}
}

// A statement of a background projection that PostgreSQL refuses stops the
// projection on the event whose handler executed it, as an error the handler
// returns does: the events before it in the round are applied, and none
// after it.
func TestBackgroundProjectionStopsOnTheEventWhoseStatementFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			// No account: the column is NOT NULL.
			return tx.Exec(ctx, `INSERT INTO ledger (event_key, account_id, version, amount, recorded_at) VALUES ($1, NULL, 0, 0, now())`, e.Key().String())
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)
	var tokens []string
	for _, amount := range []int64{1, 13, 2, 3} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, res.Token)
	}
	run(t, f.app)
	err := ledger.Await(awaitCtx(t), tokens[3])
	wantCode(t, err, connect.CodeInternal)
	if ledger.Err() == nil {
		t.Error("Err() = nil, want the projection's error")
	}
	if got := ledgerRows(t, f.db); got != 1 {
		t.Errorf("ledger rows = %d, want 1", got)
	}
	before, err := store.ParseEventKey(tokens[0])
	if err != nil {
		t.Fatal(err)
	}
	failed, err := store.ParseEventKey(tokens[1])
	if err != nil {
		t.Fatal(err)
	}
	var seq uint64
	if err := f.db.QueryRow(ctx, `SELECT seq FROM urdr_followers WHERE name = 'ledger' AND shard = $1`, before.Shard).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	if seq != before.Seq {
		t.Errorf("the projection stopped at shard %d seq %d, want %d", before.Shard, seq, before.Seq)
	}
	var at uint64
	var stopped bool
	if err := f.db.QueryRow(ctx, `SELECT seq, stopped FROM urdr_failures WHERE name = 'ledger' AND shard = $1`, failed.Shard).Scan(&at, &stopped); err != nil {
		t.Fatal(err)
	}
	if at != failed.Seq || !stopped {
		t.Errorf("the failure is recorded on seq %d (stopped %v), want stopped on %d", at, stopped, failed.Seq)
	}

	// A retry of the event fails on the same statement, and leaves the
	// event skipped.
	if err := ledger.SkipFailed(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), tokens[3]); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ledger.Retry(ctx, failed), connect.CodeFailedPrecondition)
	skipped, err := ledger.Skipped(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || skipped[0].Key != failed {
		t.Errorf("skipped = %v, want the event %s still", skipped, failed)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d, want 3 without the skipped one", got)
	}
}

// A statement PostgreSQL refuses before it runs it, as one on a table that
// does not exist, stops the projection on its event too.
func TestBackgroundProjectionStopsOnTheEventWhoseStatementCannotBePrepared(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			return tx.Exec(ctx, `INSERT INTO no_such_table (event_key) VALUES ($1)`, e.Key().String())
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)
	var tokens []string
	for _, amount := range []int64{1, 13, 2} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, res.Token)
	}
	run(t, f.app)
	wantCode(t, ledger.Await(awaitCtx(t), tokens[2]), connect.CodeInternal)
	failed, err := store.ParseEventKey(tokens[1])
	if err != nil {
		t.Fatal(err)
	}
	var at uint64
	var stopped bool
	if err := f.db.QueryRow(ctx, `SELECT seq, stopped FROM urdr_failures WHERE name = 'ledger' AND shard = $1`, failed.Shard).Scan(&at, &stopped); err != nil {
		t.Fatal(err)
	}
	if at != failed.Seq || !stopped {
		t.Errorf("the failure is recorded on seq %d (stopped %v), want stopped on %d", at, stopped, failed.Seq)
	}
	if err := ledger.SkipFailed(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), tokens[2]); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ledger.Retry(ctx, failed), connect.CodeFailedPrecondition)
}

// A statement the driver cannot send, as one with an argument that is not
// of its column's type, stops the projection on its event too.
func TestBackgroundProjectionStopsOnTheEventWhoseStatementCannotBeSent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.On(ledger, f.accounts, func(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if e.Event.GetDeposited().GetAmount() == 13 {
			return tx.Exec(ctx, `INSERT INTO ledger (event_key, account_id, version, amount, recorded_at) VALUES ($1, $2, $3, 0, now())`,
				e.Key().String(), e.ID, struct{ no int }{1})
		}
		return projectLedger(ctx, tx, e)
	})
	f.migrate(t, ledgerTable)
	var tokens []string
	for _, amount := range []int64{1, 13, 2} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, res.Token)
	}
	run(t, f.app)
	wantCode(t, ledger.Await(awaitCtx(t), tokens[2]), connect.CodeInternal)
	failed, err := store.ParseEventKey(tokens[1])
	if err != nil {
		t.Fatal(err)
	}
	var at uint64
	var stopped bool
	if err := f.db.QueryRow(ctx, `SELECT seq, stopped FROM urdr_failures WHERE name = 'ledger' AND shard = $1`, failed.Shard).Scan(&at, &stopped); err != nil {
		t.Fatal(err)
	}
	if at != failed.Seq || !stopped {
		t.Errorf("the failure is recorded on seq %d (stopped %v), want stopped on %d", at, stopped, failed.Seq)
	}
	if err := ledger.SkipFailed(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(awaitCtx(t), tokens[2]); err != nil {
		t.Fatal(err)
	}
	wantCode(t, ledger.Retry(ctx, failed), connect.CodeFailedPrecondition)
}
