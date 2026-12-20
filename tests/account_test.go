package urdr_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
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
// commands.
type fixture struct {
	// another opens the database again, as another process would.
	cell     urdr.Cell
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

// newRetainingFixture is newFixture on a store that keeps command outcomes
// for retention (postgres.WithOutcomeRetention).
func newRetainingFixture(t *testing.T, retention time.Duration) *fixture {
	t.Helper()
	db, _ := testStoreWith(t, own)
	return newFixtureFor(db, func() store.Store { return postgres.New(db, postgres.WithOutcomeRetention(retention)) })
}

// newFixtureFor is the fixture on the database db is a connection to,
// which another opens.
func newFixtureFor(db *pgxpool.Pool, another func() store.Store, opts ...urdr.Option) *fixture {
	return accountFixture(db, another, urdr.New(another(), opts...))
}

type fixtureFactory func(*testing.T, ...urdr.Option) *fixture

func accountApps(t *testing.T, run func(*testing.T, fixtureFactory)) {
	t.Helper()
	t.Run("embedded", func(t *testing.T) { run(t, newFixture) })
	t.Run("cell", func(t *testing.T) { run(t, newCellFixture) })
}

func newCellFixture(t *testing.T, opts ...urdr.Option) *fixture {
	t.Helper()
	return newCellFixtureWith(t, nil, opts...)
}

func newCellFixtureWith(t *testing.T, pgOpts []postgres.Option, opts ...urdr.Option) *fixture {
	t.Helper()
	db := postgrestest.Pool(t)
	c, err := postgres.NewCell(t.Context(), db, []string{"account", "late"}, pgOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	f := accountFixture(db, nil, urdr.ConnectClient(c, opts...))
	f.cell = c
	return f
}

func accountFixture(db *pgxpool.Pool, another func() store.Store, app *urdr.App) *fixture {
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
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
	if f.cell != nil {
		res, err := f.cell.ReadLatest(t.Context(), urdrv1.ReadLatestRequest_builder{Limit: uint32(n)}.Build())
		if err != nil || len(res.GetRecords()) != n {
			t.Fatal(res, err)
		}
		return
	}
	log := f.another()
	eventually(t, "the log has the events to read", func() bool {
		records, _, err := log.ReadAfter(t.Context(), nil, nil, n)
		if err != nil {
			t.Fatal(err)
		}
		return len(records) >= n
	})
}

// balance reads committed state through a fresh stream.
func (f *fixture) balance(t *testing.T, id string) int64 {
	t.Helper()
	if f.cell != nil {
		stream := urdr.NewStream[Account, *testv1.AccountEvent](urdr.ConnectClient(f.cell), "account")
		state, _, err := stream.StateAt(t.Context(), id, 0)
		if err != nil {
			t.Fatal(err)
		}
		return state.Balance
	}
	return accountBalance(t, f.another(), id)
}

func accountBalance(t *testing.T, s store.Store, id string) int64 {
	t.Helper()
	stream := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(s), "account")
	state, _, err := stream.StateAt(t.Context(), id, 0)
	if err != nil {
		t.Fatal(err)
	}
	return state.Balance
}

// migrate creates urdr's tables, the balances, and the given read-model
// tables.
func (f *fixture) migrate(t *testing.T, ddl ...string) {
	t.Helper()
	ctx := context.Background()
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range ddl {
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
func nextPosition(t *testing.T, position string) string {
	t.Helper()
	source, _, err := store.PositionSource(position)
	if err != nil {
		t.Fatal(err)
	}
	k := tokenKey(t, position)
	k.Seq++
	return store.ScopePosition(source, k.String())
}

func localToken(token string) string {
	_, local, err := store.PositionSource(token)
	if err != nil {
		return token
	}
	return local
}
