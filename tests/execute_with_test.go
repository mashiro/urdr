package urdr_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

const receiptsTable = `CREATE TABLE receipts (account_id text NOT NULL, token text NOT NULL)`

// receipt is ExecuteWith's function writing the caller's own row.
func receipt(calls *int) func(context.Context, store.Tx, urdr.Result[Account]) error {
	return func(ctx context.Context, tx store.Tx, res urdr.Result[Account]) error {
		*calls++
		return tx.Exec(ctx, `INSERT INTO receipts (account_id, token) VALUES ($1, $2)`, res.ID, res.Token)
	}
}

func countReceipts(t *testing.T, f *fixture) int {
	t.Helper()
	var n int
	if err := f.db.QueryRow(t.Context(), `SELECT count(*) FROM receipts`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestExecuteWithCommitsTheCallersWritesWithTheEvents(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, receiptsTable)
	calls := 0
	res, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 10), "d1"), func(ctx context.Context, tx store.Tx, res urdr.Result[Account]) error {
		// The inline projections ran first, in the same transaction.
		var balance int64
		if err := tx.QueryRow(ctx, `SELECT balance FROM balances WHERE account_id = $1`, res.ID).Scan(&balance); err != nil {
			return err
		}
		if balance != 10 || res.State.Balance != 10 || res.Version != 1 || res.Token == "" {
			t.Errorf("also saw balance %d and %+v, want the deposit's", balance, res)
		}
		return receipt(&calls)(ctx, tx, res)
	})
	if err != nil {
		t.Fatal(err)
	}
	var token string
	if err := f.db.QueryRow(ctx, `SELECT token FROM receipts WHERE account_id = '1'`).Scan(&token); err != nil {
		t.Fatal(err)
	}
	if token != res.Token {
		t.Errorf("receipt at %q, want the command's token %q", token, res.Token)
	}

	// The same command id replays its outcome without running it again.
	if _, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 10), "d1"), receipt(&calls)); err != nil {
		t.Fatal(err)
	}
	// A rejected command does not run it.
	_, err = f.withdraw.ExecuteWith(ctx, withdrawReq("1", 100), receipt(&calls))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if calls != 1 || countReceipts(t, f) != 1 {
		t.Errorf("also ran %d times, %d receipts; want once", calls, countReceipts(t, f))
	}
}

func TestExecuteWithRollsBackOnTheFunctionsError(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, receiptsTable)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	events := countEvents(t, f.db)
	failed := errors.New("the caller's write failed")
	_, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 5), "d2"), func(ctx context.Context, tx store.Tx, res urdr.Result[Account]) error {
		if err := tx.Exec(ctx, `INSERT INTO receipts (account_id, token) VALUES ($1, $2)`, res.ID, res.Token); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("ExecuteWith = %v, want the function's error", err)
	}
	if n := countEvents(t, f.db); n != events {
		t.Errorf("%d events after the failure, want %d", n, events)
	}
	if n := countReceipts(t, f); n != 0 {
		t.Errorf("%d receipts after the failure, want none", n)
	}
	if b := f.balance(t, "1"); b != 10 {
		t.Errorf("balance %d after the failure, want 10", b)
	}
	// No outcome was recorded under the command id: it runs when sent
	// again.
	calls := 0
	res, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 5), "d2"), receipt(&calls))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || res.State.Balance != 15 {
		t.Errorf("the command sent again ran also %d times with balance %d, want once with 15", calls, res.State.Balance)
	}
}

func TestExecuteWithRunsForACommandThatDecidesNoEvent(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, receiptsTable)
	nothing := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil })
	calls := 0
	res, err := nothing.ExecuteWith(ctx, testv1.NoopRequest_builder{AccountId: "1"}.Build(), receipt(&calls))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || res.Token != "" || countReceipts(t, f) != 1 {
		t.Errorf("also ran %d times, token %q, %d receipts; want once with empty token", calls, res.Token, countReceipts(t, f))
	}
}

func TestExecuteWithSeesTheIDsTheCommandMade(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, receiptsTable)
	calls := 0
	// No account id: open makes one (WithNewID).
	res, err := f.open.ExecuteWith(ctx, openReq("", "owner@example.com"), receipt(&calls))
	if err != nil {
		t.Fatal(err)
	}
	var id string
	if err := f.db.QueryRow(ctx, `SELECT account_id FROM receipts`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id == "" || id != res.ID {
		t.Errorf("also saw id %q, want the one the command made, %q", id, res.ID)
	}
}

// A statement of the function that fails is the function's failure, as it
// is returned: it is not the command's decision, and nothing is recorded
// under the command id.
func TestAFailedStatementOfExecuteWithsFunctionIsNotTheCommandsOutcome(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, `CREATE TABLE receipts (account_id text PRIMARY KEY, token text NOT NULL)`)
	calls := 0
	if _, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 10), "d1"), receipt(&calls)); err != nil {
		t.Fatal(err)
	}
	_, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 5), "d2"), receipt(&calls))
	var taken *pgconn.PgError
	if !errors.As(err, &taken) || taken.Code != "23505" || connect.CodeOf(err) == connect.CodeAlreadyExists {
		t.Fatalf("ExecuteWith whose function took a taken key = %v, want the unique violation as the function returned it", err)
	}
	if _, err := f.db.Exec(ctx, `DELETE FROM receipts`); err != nil {
		t.Fatal(err)
	}
	calls = 0
	res, err := f.deposit.ExecuteWith(ctx, withID(depositReq("1", 5), "d2"), receipt(&calls))
	if err != nil || calls != 1 || res.State.Balance != 15 {
		t.Fatalf("the command sent again = %v, the function ran %d times, balance %d; want it to run once with 15", err, calls, res.State.Balance)
	}
}

// A command that decides no event has nothing the function could be called
// early with: it runs once, when the append is known to stand. A command id
// sent again and a stream another process has moved past the kept state do
// not run it for an append that is refused.
func TestExecuteWithRunsOnceForACommandThatDecidesNoEvent(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, receiptsTable)
	other := newFixtureFor(f.db, f.another)
	nothing := func(f *fixture) *urdr.Command[Account, *testv1.NoopRequest] {
		return urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
			func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil },
			urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
	}
	here, there := nothing(f), nothing(other)
	noop := func() *testv1.NoopRequest { return testv1.NoopRequest_builder{AccountId: "1"}.Build() }
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	calls := 0
	for range 2 {
		if _, err := here.ExecuteWith(ctx, withID(noop(), "n1"), receipt(&calls)); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 || countReceipts(t, f) != 1 {
		t.Errorf("a command id sent twice ran the function %d times, %d receipts; want once", calls, countReceipts(t, f))
	}
	// The other process keeps the stream, and this one moves it on.
	if _, err := there.Execute(ctx, noop()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	calls = 0
	res, err := there.ExecuteWith(ctx, withID(noop(), "n2"), receipt(&calls))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || res.State.Balance != 20 || countReceipts(t, f) != 2 {
		t.Errorf("on a kept state behind the stream the function ran %d times with balance %d, %d receipts; want once with 20",
			calls, res.State.Balance, countReceipts(t, f))
	}
}
