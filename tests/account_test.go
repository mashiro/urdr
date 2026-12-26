package urdr_test

import (
	"cmp"
	"context"
	"crypto/rand"
	"os"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/commandtoken"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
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

// testStore opens the same Cell for each App. Only application tables use
// the pool directly. The memory and FDB suites keep those tables in PostgreSQL.
func testStore(t *testing.T, opts ...poolOption) (*pgxpool.Pool, func() urdr.Cell) {
	t.Helper()
	return testCellStore(t, 4, 0, opts...)
}

func testCellStore(t *testing.T, shards int, retention time.Duration, opts ...poolOption) (*pgxpool.Pool, func() urdr.Cell) {
	t.Helper()
	pool, c, _ := openTestCell(t, shards, retention, 0, opts...)
	return pool, func() urdr.Cell { return c }
}

// openTestCell returns the Cell with a function that starts another epoch, as an
// operator does after a restore, and opens it again. c is then from before. A
// lifetime of 0 is the default one of tokens. restart takes the ledger of the
// timers, if the Cell has one.
func openTestCell(t *testing.T, shards int, retention, lifetime time.Duration, opts ...poolOption) (pool *pgxpool.Pool, c urdr.Cell, restart func(recovery.TimerLedger) urdr.Cell) {
	t.Helper()
	pool, c, open := openRecoveryCell(t, shards, retention, lifetime, opts...)
	return pool, c, func(ledger recovery.TimerLedger) urdr.Cell {
		t.Helper()
		return open(func(s recovery.Storage) { resumeTestBackup(t, s, ledger) })
	}
}

func openRecoveryCell(t *testing.T, shards int, retention, lifetime time.Duration, opts ...poolOption) (pool *pgxpool.Pool, c urdr.Cell, restart func(func(recovery.Storage)) urdr.Cell) {
	t.Helper()
	pool, c, reopen, storage := openDatabase(t, shards, retention, lifetime, opts...)
	return pool, c, func(recoverCell func(recovery.Storage)) urdr.Cell {
		t.Helper()
		s, err := storage()
		if err != nil {
			t.Fatal(err)
		}
		// The PostgreSQL recovery handle borrows the pool used by reopen.
		recoverCell(s)
		c, err := reopen(retention)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
}

// openDatabase returns a Cell on a fresh database. reopen opens the same one as
// a process that keeps outcomes for another time.
func openDatabase(t *testing.T, shards int, retention, lifetime time.Duration, opts ...poolOption) (pool *pgxpool.Pool, c urdr.Cell, reopen func(retention time.Duration) (urdr.Cell, error), storage func() (recovery.Storage, error)) {
	t.Helper()
	pool = postgrestest.Pool(t)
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
	var err error
	epochs := sync.OnceValue(func() recovery.EpochDirectory { return recovery.EpochDirectory(t.TempDir()) })
	switch os.Getenv("URDR_TEST_CELL") {
	case "memory":
		m := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: shards, OutcomeRetention: retention, TokenLifetime: lifetime})
		c = m
		reopen = func(d time.Duration) (urdr.Cell, error) { return m.ReopenWithRetention(d) }
		storage = func() (recovery.Storage, error) { return m.Recovery(epochs()), nil }
	case "foundationdb":
		id := "test-" + rand.Text()
		file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
		reopen = func(retention time.Duration) (urdr.Cell, error) {
			return foundationdb.OpenDomain(file, id, id, shards, foundationdb.WithOutcomeRetention(retention), foundationdb.WithTokenLifetime(cmp.Or(lifetime, commandtoken.DefaultLifetime)))
		}
		storage = func() (recovery.Storage, error) {
			return foundationdb.OpenDomainRecovery(t.Context(), file, id, id, shards, epochs())
		}
		c, err = reopen(retention)
	case "postgres", "":
		reopen = func(retention time.Duration) (urdr.Cell, error) {
			return postgres.NewCell(t.Context(), pool, postgres.WithShards(shards), postgres.WithOutcomeRetention(retention), postgres.WithTokenLifetime(cmp.Or(lifetime, commandtoken.DefaultLifetime)))
		}
		storage = func() (recovery.Storage, error) { return postgres.NewRecovery(t.Context(), pool, epochs()) }
		c, err = reopen(retention)
	default:
		t.Fatal("unknown URDR_TEST_CELL")
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return pool, c, reopen, storage
}

func resumeTestBackup(t *testing.T, s recovery.Storage, ledger recovery.TimerLedger) {
	t.Helper()
	if err := s.Isolate(t.Context(), recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	report, err := s.Inspect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a := recovery.Approval{Epoch: report.Epoch, Digest: report.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
	for _, q := range report.Questions {
		a.Evidence[q] = "nothing was lost"
	}
	if ledger != nil {
		if a.Timers, _, err = recovery.ReviewTimers(t.Context(), s, ledger); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Resume(t.Context(), a); err != nil {
		t.Fatal(err)
	}
}

// fixture is an app on a fresh database with the account stream, its
// commands.
type fixture struct {
	// another opens the database again, as another process would.
	cell     urdr.Cell
	another  func() urdr.Cell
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
	db, another := testStore(t, pgOpts...)
	return newFixtureFor(db, another, opts...)
}

func newRetainingFixture(t *testing.T, retention time.Duration) *fixture {
	t.Helper()
	db, another := testCellStore(t, 4, retention)
	return newFixtureFor(db, another)
}

// newFixtureFor is the fixture on the database db is a connection to,
// which another opens.
func newFixtureFor(db *pgxpool.Pool, another func() urdr.Cell, opts ...urdr.Option) *fixture {
	c := another()
	f := accountFixture(db, another, urdr.New(c, opts...))
	f.cell = c
	return f
}

func accountFixture(db *pgxpool.Pool, another func() urdr.Cell, app *urdr.App) *fixture {
	accounts := testv1.NewAccountStream[Account](app)
	return &fixture{
		another:  another,
		db:       db,
		app:      app,
		accounts: accounts,
		// From protoc-gen-urdr: with its command id, and a new account id
		// when the request names none.
		open: testv1.NewAccountServiceOpenCommand(accounts, Account.OpenAccount, urdr.WithoutAuthorization),
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"), urdr.WithoutAuthorization),
		// From protoc-gen-urdr: with its command id and the version it
		// expects.
		withdraw: testv1.NewAccountServiceWithdrawCommand(accounts, Account.Withdraw, urdr.WithoutAuthorization),
	}
}

// readable waits until the log has n events to read.
func (f *fixture) readable(t *testing.T, n int) {
	t.Helper()
	res, err := f.cell.ReadLatest(t.Context(), urdrv1.ReadLatestRequest_builder{Limit: uint32(n)}.Build())
	if err != nil || len(res.GetRecords()) != n {
		t.Fatal(res, err)
	}
}

func (f *fixture) balance(t *testing.T, id string) int64 {
	t.Helper()
	return accountBalance(t, f.cell, id)
}

func accountBalance(t *testing.T, c urdr.Cell, id string) int64 {
	t.Helper()
	stream := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(c), "account")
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

func countEvents(t *testing.T, c urdr.Cell) int {
	t.Helper()
	out, err := c.ReadActivity(t.Context(), urdrv1.ReadActivityRequest_builder{BucketNanos: int64(time.Hour)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return int(out.GetTotalEvents())
}

// nextPosition constructs a well-formed position not yet in the log.
func nextPosition(t *testing.T, position string) string {
	t.Helper()
	at, err := store.ParsePosition(position)
	if err != nil {
		t.Fatal(err)
	}
	last := len(at.Key) - 1
	at.Key = at.Key[:last] + string([]byte{at.Key[last] + 1})
	return at.String()
}

// unknownCursor is a cursor at an event that the empty log of a cell lacks.
func unknownCursor(cell urdr.Cell) string {
	source := cell.PositionInfo().GetSource()
	pos := store.Position{Source: source, Epoch: cell.Epoch(), Key: "unknown"}.String()
	return logposition.New(source, cell.Shards(), logposition.Started(cell.Epoch())).Cursor(map[int]string{0: pos})
}

// allowAny is a check of a gateway that lets everyone pass.
func allowAny[C proto.Message](context.Context, C) *connect.Error { return nil }
