package urdr_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// Account is the domain urdr's tests run on.
type Account struct {
	Open    bool
	Email   string
	Balance int64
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
	}
	return a
}

func (a Account) OpenAccount(_ context.Context, cmd *testv1.OpenRequest) ([]*testv1.AccountEvent, error) {
	if a.Open {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "already open")
	}
	return urdr.Events(testv1.AccountEvent_builder{
		Opened: testv1.Opened_builder{Email: cmd.GetEmail()}.Build(),
	}.Build()), nil
}

func (a Account) Deposit(_ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
	if cmd.GetAmount() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "amount must be positive")
	}
	return urdr.Events(testv1.AccountEvent_builder{
		Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build(),
	}.Build()), nil
}

func (a Account) Withdraw(_ context.Context, cmd *testv1.WithdrawRequest) ([]*testv1.AccountEvent, error) {
	if cmd.GetAmount() > a.Balance {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "insufficient balance")
	}
	return urdr.Events(testv1.AccountEvent_builder{
		Withdrawn: testv1.Withdrawn_builder{Amount: cmd.GetAmount()}.Build(),
	}.Build()), nil
}

// poolOption customizes a test database's pgxpool.Config.
type poolOption func(*pgxpool.Config)

func maxConns(n int32) poolOption {
	return func(cfg *pgxpool.Config) { cfg.MaxConns = n }
}

// testStore returns a fresh PostgreSQL database for the test, and a way to
// open stores on it.
func testStore(t *testing.T, opts ...poolOption) (*pgxpool.Pool, func() store.Store) {
	t.Helper()
	return testStoreWith(t, own, opts...)
}

// testStoreWith is testStore with the stores' Signal and Leases.
func testStoreWith(t *testing.T, c components, opts ...poolOption) (*pgxpool.Pool, func() store.Store) {
	t.Helper()
	pool := postgrestest.Pool(t)
	if len(opts) > 0 {
		cfg := pool.Config().Copy()
		for _, opt := range opts {
			opt(cfg)
		}
		custom, err := pgxpool.NewWithConfig(context.Background(), cfg)
		if err != nil {
			t.Fatalf("testStoreWith: open custom pool: %v", err)
		}
		pool.Close()
		pool = custom
		t.Cleanup(pool.Close)
	}
	return pool, func() store.Store { return postgres.New(pool, c.options()...) }
}

// fixture is an app on a fresh database with the account stream, its
// commands, and an inline projection of balances.
type fixture struct {
	// another opens the database again, as another process would.
	another  func() store.Store
	db       *pgxpool.Pool
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	open     *urdr.Command[Account, *testv1.OpenRequest]
	deposit  *urdr.Command[Account, *testv1.DepositRequest]
	withdraw *urdr.Command[Account, *testv1.WithdrawRequest]
}

func newFixture(t *testing.T, opts ...urdr.Option) *fixture {
	t.Helper()
	return newFixtureOn(t, nil, opts...)
}

// newFixtureOn is newFixture on a pool configured by pgOpts, for tests
// whose Run needs more connections than the default pool has.
func newFixtureOn(t *testing.T, pgOpts []poolOption, opts ...urdr.Option) *fixture {
	t.Helper()
	return newFixtureWith(t, own, pgOpts, opts...)
}

// newFixtureWith is newFixtureOn with the stores' Signal and Leases.
func newFixtureWith(t *testing.T, c components, pgOpts []poolOption, opts ...urdr.Option) *fixture {
	t.Helper()
	db, another := testStoreWith(t, c, pgOpts...)
	return newFixtureFor(db, another, opts...)
}

// newFixtureFor is the fixture on the database db is a connection to,
// which another opens.
func newFixtureFor(db *pgxpool.Pool, another func() store.Store, opts ...urdr.Option) *fixture {
	app := urdr.New(another(), opts...)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.On(urdr.NewInline(app, "balances"), accounts, projectBalances)
	return &fixture{
		another:  another,
		db:       db,
		app:      app,
		accounts: accounts,
		// From protoc-gen-urdr: with its command id, and a new account id
		// when the request names none.
		open: testv1.NewAccountServiceOpenCommand(accounts, Account.OpenAccount),
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)),
		// From protoc-gen-urdr: with its command id and the version it
		// expects.
		withdraw: testv1.NewAccountServiceWithdrawCommand(accounts, Account.Withdraw),
	}
}

// readable waits until the log has n events to read.
func (f *fixture) readable(t *testing.T, n int) {
	t.Helper()
	log := f.another()
	eventually(t, "the log has the events to read", func() bool {
		records, _, err := log.ReadAfter(t.Context(), nil, nil, n)
		if err != nil {
			t.Fatal(err)
		}
		return len(records) >= n
	})
}

const balancesTable = `CREATE TABLE balances (account_id text PRIMARY KEY, balance bigint NOT NULL)`

func projectBalances(ctx context.Context, tx store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	var change int64
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
	case testv1.AccountEvent_Deposited_case:
		change = e.Event.GetDeposited().GetAmount()
	case testv1.AccountEvent_Withdrawn_case:
		change = -e.Event.GetWithdrawn().GetAmount()
	case testv1.AccountEvent_MoneyIn_case:
		change = e.Event.GetMoneyIn().GetCents() / 100
	}
	return tx.Exec(ctx, `
		INSERT INTO balances (account_id, balance) VALUES ($1, $2)
		ON CONFLICT (account_id) DO UPDATE SET balance = balances.balance + $2`, e.ID, change)
}

// balance reads an account's balance from the inline projection.
func (f *fixture) balance(t *testing.T, id string) int64 {
	t.Helper()
	var b int64
	err := f.db.QueryRow(t.Context(), `SELECT balance FROM balances WHERE account_id = $1`, id).Scan(&b)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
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
		if _, err := f.db.Exec(ctx, q); err != nil {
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

func countEvents(t *testing.T, db *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := db.QueryRow(t.Context(), `SELECT count(*) FROM urdr_events`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func tokenKey(t *testing.T, token string) store.EventKey {
	t.Helper()
	k, err := store.ParseEventKey(token)
	if err != nil {
		t.Fatalf("ParseEventKey(%q): %v", token, err)
	}
	return k
}

// localToken is only for assertions about database-local keys and span attributes.
func localToken(token string) string {
	_, local, err := store.PositionSource(token)
	if err != nil {
		return token
	}
	return local
}
