package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"connectrpc.com/connect"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/pgtest"
	"github.com/mashiro/urdr/postgres"
)

// Account is the domain urdr's tests run on.
type Account struct {
	Open          bool
	Email         string
	ReferrerEmail string
	Balance       int64
	// MoneyIns counts the deposits seen as MoneyIn, the newer shape.
	MoneyIns int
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
	case testv1.AccountEvent_MoneyIn_case:
		a.Balance += e.GetMoneyIn().GetCents() / 100
		a.MoneyIns++
	case testv1.AccountEvent_Referred_case:
		a.ReferrerEmail = e.GetReferred().GetReferrerEmail()
	}
	return a
}

func (a Account) Refer(_ context.Context, cmd *testv1.ReferRequest) ([]*testv1.AccountEvent, error) {
	return urdr.Events(testv1.AccountEvent_builder{
		Referred: testv1.Referred_builder{ReferrerId: cmd.GetReferrerId(), ReferrerEmail: cmd.GetReferrerEmail()}.Build(),
	}.Build()), nil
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

// fixture is an app on a fresh database with the account stream, its
// commands, and an inline projection of balances.
type fixture struct {
	pool     *pgxpool.Pool
	db       *sql.DB
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	open     *urdr.Command[Account, testv1.OpenRequest]
	deposit  *urdr.Command[Account, testv1.DepositRequest]
	withdraw *urdr.Command[Account, testv1.WithdrawRequest]
	refer    *urdr.Command[Account, testv1.ReferRequest]
}

func newFixture(t *testing.T, opts ...urdr.Option) *fixture {
	t.Helper()
	pool := pgtest.Pool(t)
	store := postgres.New(pool)
	app := urdr.New(store, opts...)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.On(urdr.NewInline(app, "balances"), accounts, projectBalances)
	return &fixture{
		pool:     pool,
		db:       store.DB(),
		app:      app,
		accounts: accounts,
		open: urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
			urdr.CommandID((*testv1.OpenRequest).GetCommandId)),
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.CommandID((*testv1.DepositRequest).GetCommandId)),
		withdraw: urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw,
			urdr.CommandID((*testv1.WithdrawRequest).GetCommandId)),
		refer: urdr.NewCommand(accounts, (*testv1.ReferRequest).GetAccountId, Account.Refer),
	}
}

const balancesTable = `CREATE TABLE balances (account_id text PRIMARY KEY, balance bigint NOT NULL)`

func projectBalances(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	var change int64
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
	case testv1.AccountEvent_Deposited_case:
		change = e.Event.GetDeposited().GetAmount()
	case testv1.AccountEvent_Withdrawn_case:
		change = -e.Event.GetWithdrawn().GetAmount()
	case testv1.AccountEvent_MoneyIn_case:
		change = e.Event.GetMoneyIn().GetCents() / 100
	case testv1.AccountEvent_Referred_case:
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO balances (account_id, balance) VALUES ($1, $2)
		ON CONFLICT (account_id) DO UPDATE SET balance = balances.balance + $2`, e.ID, change)
	return err
}

// balance reads an account's balance from the inline projection.
func (f *fixture) balance(t *testing.T, id string) int64 {
	t.Helper()
	var b int64
	err := f.db.QueryRow(`SELECT balance FROM balances WHERE account_id = $1`, id).Scan(&b)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	return b
}

// migrate creates urdr's tables, the balances, and the given read-model
// tables.
func (f *fixture) migrate(t *testing.T, ddl ...string) {
	t.Helper()
	ctx := context.Background()
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range append([]string{balancesTable}, ddl...) {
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

// withID gives a command message its command id.
func withID[M interface{ SetCommandId(string) }](msg M, id string) M {
	msg.SetCommandId(id)
	return msg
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
