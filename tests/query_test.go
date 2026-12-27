package urdr_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// Get answers GetAccount from an account's state.
func (a Account) Get(_ context.Context, q *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
	if !a.Open {
		return nil, connect.Errorf(connect.CodeNotFound, "account %s is not open", q.GetAccountId())
	}
	return testv1.GetAccountResponse_builder{Email: a.Email, Balance: a.Balance}.Build(), nil
}

func getAccountReq(id string) *testv1.GetAccountRequest {
	return testv1.GetAccountRequest_builder{AccountId: id}.Build()
}

func TestStateQueryAnswersFromTheStreamsState(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	get := testv1.NewAccountServiceGetAccountQuery(f.accounts, Account.Get)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	got, err := get(ctx, getAccountReq("1"))
	if err != nil {
		t.Fatal(err)
	}
	if got.GetEmail() != "a@example.com" || got.GetBalance() != 5 || got.GetVersion() != deposited.Version {
		t.Errorf("GetAccount = %v, want a@example.com with 5 at version %d", got, deposited.Version)
	}

	// No events: NotFound, without reading.
	_, err = get(ctx, getAccountReq("2"))
	wantCode(t, err, connect.CodeNotFound)
	_, err = get(ctx, getAccountReq(""))
	wantCode(t, err, connect.CodeInvalidArgument)

	// A deposit to an account never opened: the state's own NotFound.
	if _, err := f.deposit.Execute(ctx, depositReq("3", 5)); err != nil {
		t.Fatal(err)
	}
	_, err = get(ctx, getAccountReq("3"))
	wantCode(t, err, connect.CodeNotFound)

	// An error that is not a Connect error is Internal.
	failing := urdr.StateQuery(f.accounts, (*testv1.GetAccountRequest).GetAccountId,
		func(Account, context.Context, *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
			return nil, errors.New("the disk is on fire")
		})
	_, err = failing(ctx, getAccountReq("1"))
	wantCode(t, err, connect.CodeInternal)
}

// listLedger lists an account's movements.
func listLedger(db *pgxpool.Pool) urdr.Handler[*testv1.ListLedgerRequest, *testv1.ListLedgerResponse] {
	return func(ctx context.Context, q *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
		rows, err := db.Query(ctx, `SELECT amount FROM ledger WHERE account_id = $1 ORDER BY version`, q.GetAccountId())
		if err != nil {
			return nil, err
		}
		amounts, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		return testv1.ListLedgerResponse_builder{Amounts: amounts}.Build(), err
	}
}

func listLedgerReq(id, after string) *testv1.ListLedgerRequest {
	return testv1.ListLedgerRequest_builder{AccountId: id, After: after}.Build()
}

func TestAwaitQueryReadsAfterTheCommandsEvent(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewView(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, ledgerWriter(f.db))
	f.migrate(t, ledgerTable)
	list := testv1.NewAccountServiceListLedgerQuery(ledger, listLedger(f.db))
	urdrtest.Run(t, f.app)

	var last urdr.Result[Account]
	for amount := int64(1); amount <= 5; amount++ {
		r, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		last = r
	}
	page, err := list(ctx, listLedgerReq("1", last.Token))
	if err != nil {
		t.Fatal(err)
	}
	if got := page.GetAmounts(); !slices.Equal(got, []int64{1, 2, 3, 4, 5}) {
		t.Errorf("amounts = %v, want 1 to 5", got)
	}
	_, err = list(ctx, listLedgerReq("1", "0:9999"))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestWithPageSizeMisusedPanics(t *testing.T) {
	t.Parallel()
	for name, call := range map[string]func(){
		"no page":            func() { urdr.WithPageSize(0, 10) },
		"a default too big":  func() { urdr.WithPageSize(20, 10) },
		"the most of int32s": func() { urdr.WithPageSize(10, math.MaxInt32) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("no panic")
				}
			}()
			call()
		})
	}
}

func TestQueryErrors(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewView(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, ledgerWriter(f.db))
	f.migrate(t, ledgerTable)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// A state query answering no response.
	none := urdr.StateQuery(f.accounts, (*testv1.GetAccountRequest).GetAccountId,
		func(Account, context.Context, *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
			return nil, nil
		},
		urdr.WithResponseVersion((*testv1.GetAccountResponse).SetVersion))
	_, err := none(ctx, getAccountReq("1"))
	wantCode(t, err, connect.CodeInternal)

	// The observer does not run, so waiting runs into the deadline.
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	list := testv1.NewAccountServiceListLedgerQuery(ledger, listLedger(f.db))
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err = list(short, listLedgerReq("1", deposited.Token))
	wantCode(t, err, connect.CodeDeadlineExceeded)
	var ce *connect.Error
	if !errors.As(err, &ce) {
		t.Errorf("err = %T, want a *connect.Error", err)
	}
}
