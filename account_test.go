package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/pgtest"
	"github.com/mashiro/urdr/postgres"
)

// Account is the domain urdr's tests run on.
type Account struct {
	Open    bool
	Email   string
	Balance int64
}

func (a Account) Apply(e *testv1.AccountEvent) Account {
	switch e.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
		a.Open = true
		a.Email = e.GetOpened().GetEmail()
	case testv1.AccountEvent_Deposited_case:
		a.Balance += e.GetDeposited().GetAmount()
	case testv1.AccountEvent_Withdrawn_case:
		a.Balance -= e.GetWithdrawn().GetAmount()
	}
	return a
}

func (a Account) OpenAccount(_ context.Context, cmd *testv1.OpenRequest) ([]*testv1.AccountEvent, error) {
	if a.Open {
		return nil, errors.New("already open")
	}
	return urdr.Events(testv1.AccountEvent_builder{
		Opened: testv1.Opened_builder{Email: cmd.GetEmail()}.Build(),
	}.Build()), nil
}

func (a Account) Deposit(_ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
	if cmd.GetAmount() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("amount must be positive"))
	}
	return urdr.Events(testv1.AccountEvent_builder{
		Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build(),
	}.Build()), nil
}

func (a Account) Withdraw(_ context.Context, cmd *testv1.WithdrawRequest) ([]*testv1.AccountEvent, error) {
	if cmd.GetAmount() > a.Balance {
		return nil, errors.New("insufficient balance")
	}
	return urdr.Events(testv1.AccountEvent_builder{
		Withdrawn: testv1.Withdrawn_builder{Amount: cmd.GetAmount()}.Build(),
	}.Build()), nil
}

// fixture is an app on a fresh database with the account stream and its
// commands.
type fixture struct {
	db       *sql.DB
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	open     *urdr.Command[Account, testv1.OpenRequest]
	deposit  *urdr.Command[Account, testv1.DepositRequest]
	withdraw *urdr.Command[Account, testv1.WithdrawRequest]
	peek     *urdr.Command[Account, testv1.PeekRequest]
}

func newFixture(t *testing.T, opts ...urdr.Option) *fixture {
	t.Helper()
	db := pgtest.DB(t)
	app := urdr.New(postgres.New(db), opts...)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	f := &fixture{
		db:       db,
		app:      app,
		accounts: accounts,
		open:     urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount),
		deposit:  urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit),
		withdraw: urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw),
		peek: urdr.NewCommand(accounts, (*testv1.PeekRequest).GetAccountId,
			func(Account, context.Context, *testv1.PeekRequest) ([]*testv1.AccountEvent, error) { return nil, nil }),
	}
	return f
}

// migrate creates urdr's tables and the given read-model tables.
func (f *fixture) migrate(t *testing.T, ddl ...string) {
	t.Helper()
	ctx := context.Background()
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range ddl {
		if _, err := f.db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
}

func openReq(id, email string) *testv1.OpenRequest {
	return testv1.OpenRequest_builder{AccountId: id, Email: email}.Build()
}

func depositReq(id string, amount int64) *testv1.DepositRequest {
	return testv1.DepositRequest_builder{AccountId: id, Amount: amount}.Build()
}

func withdrawReq(id string, amount int64) *testv1.WithdrawRequest {
	return testv1.WithdrawRequest_builder{AccountId: id, Amount: amount}.Build()
}

// withKey returns a request carrying an Idempotency-Key.
func withKey[T any](msg *T, key string) *connect.Request[T] {
	req := connect.NewRequest(msg)
	req.Header().Set("Idempotency-Key", key)
	return req
}

func wantCode(t *testing.T, err error, want connect.Code) {
	t.Helper()
	if got := connect.CodeOf(err); err == nil || got != want {
		t.Fatalf("got error %v (code %v), want code %v", err, got, want)
	}
}

func countEvents(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM urdr_events`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
