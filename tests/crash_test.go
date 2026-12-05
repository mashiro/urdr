//go:build unix

package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/coord/redis/redistest"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/mysql"
	"github.com/mashiro/urdr/store/mysql/mysqltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	urdrsql "github.com/mashiro/urdr/store/sql"
	"github.com/mashiro/urdr/store/sqlite"
	"github.com/mashiro/urdr/store/sqlite/sqlitetest"
	"github.com/mashiro/urdr/urdrtest"
)

// The tests in this file run the application in a child process (this
// test binary again) and stop it with SIGKILL at a point where urdr's
// guarantees are at stake, then check what the database holds and what
// the application does when it runs again.

// Variables a child process reads: the point it stops at, its database
// (a PostgreSQL URL or a SQLite file, as URDR_TEST_STORE says) and the
// file its mailer writes to.
const (
	envCrashAt    = "URDR_CRASH_AT"
	envCrashDB    = "URDR_CRASH_DB"
	envCrashMails = "URDR_CRASH_MAILS"
)

// The points a child process stops at.
const (
	// After a command with the id c1 commits, before it returns.
	crashAfterCommit = "after-commit"
	// In a transfer's transaction, between its two streams' events in the
	// inline projection.
	crashInAppend = "in-append"
	// After the mailer's reaction did everything, before its progress is
	// stored.
	crashAfterReaction = "after-reaction"
	// In the transaction storing the mailer's progress, after its timer
	// was set, before it commits.
	crashInProgress = "in-progress"
	// After a bonus timer's command commits, before it is cleared.
	crashTimerAfterCommit = "timer-after-commit"
	// After the relay's Publisher took a batch, before the relay's
	// position is stored.
	crashAfterPublish = "after-publish"
)

func TestMain(m *testing.M) {
	if at := os.Getenv(envCrashAt); at != "" {
		runCrashChild(at)
		return
	}
	os.Exit(m.Run())
}

// crashApp is the application the crash tests run: accounts, with the
// balances projected inline, and a mailer reacting to each deposit on an
// account named without a dash by depositing as much on copy-<id> (a
// command it sends), mailing a receipt (a line in a file, outside the
// database) and setting a timer to deposit 1 on bonus-<id> (later,
// unless bonusAfter is 0); a withdrawal cancels the timer. A relay
// publishes every event's ID as a line in a file beside the mailer's.
type crashApp struct {
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	deposit  *urdr.Command[Account, *testv1.DepositRequest]
	withdraw *urdr.Command[Account, *testv1.WithdrawRequest]
	transfer *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest]
}

// newCrashApp builds the application on the store; crash stops the
// process when it runs the application at the point it names (in the
// test's own process, it does nothing).
func newCrashApp(s store.Store, mails string, bonusAfter time.Duration, crash func(at string)) *crashApp {
	app := urdr.New(s)
	a := &crashApp{app: app, accounts: urdr.NewStream[Account, *testv1.AccountEvent](app, "account")}
	urdr.On(urdr.NewInline(app, "balances"), a.accounts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		if err := projectBalances(ctx, tx, e); err != nil {
			return err
		}
		if e.Event.WhichEvent() == testv1.AccountEvent_Withdrawn_case && e.Metadata.Command == "urdrtest.v1.TransferRequest" {
			crash(crashInAppend)
		}
		return nil
	})
	a.deposit = urdr.NewCommand(a.accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId))
	a.withdraw = urdr.NewCommand(a.accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw,
		urdr.WithCommandID((*testv1.WithdrawRequest).GetCommandId))
	a.transfer = urdr.NewCommand2(a.accounts, (*testv1.TransferRequest).GetFromId, a.accounts, (*testv1.TransferRequest).GetToId, transfer,
		urdr.WithCommandID((*testv1.TransferRequest).GetCommandId))
	urdr.React(urdr.NewReactor(app, "mailer"), a.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if strings.Contains(r.ID, "-") {
			return nil
		}
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Deposited_case:
			amount := r.Event.GetDeposited().GetAmount()
			if _, _, err := a.deposit.Send(ctx, r, depositReq("copy-"+r.ID, amount)); err != nil {
				return err
			}
			if err := mail(mails, r.IdempotencyKey("receipt")); err != nil {
				return err
			}
			if err := a.deposit.Schedule(ctx, r, "bonus/"+r.ID, r.RecordedAt.Add(bonusAfter), depositReq("bonus-"+r.ID, 1)); err != nil {
				return err
			}
			crash(crashAfterReaction)
		case testv1.AccountEvent_Withdrawn_case:
			return a.deposit.Cancel(ctx, r, "bonus/"+r.ID)
		case testv1.AccountEvent_Opened_case, testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	urdr.Publish(urdr.NewRelay(app, "outbox", filePublisher{path: publishedPath(mails), crash: crash}), a.accounts)
	return a
}

// publishedPath is the file the relay's Publisher writes to, beside the
// mailer's.
func publishedPath(mails string) string { return mails + ".published" }

// filePublisher is a Publisher that appends each message's ID to a file,
// as a broker would keep the message, and then stops the process at
// crashAfterPublish.
type filePublisher struct {
	path  string
	crash func(at string)
}

func (p filePublisher) Publish(_ context.Context, messages []publish.Message) error {
	for _, m := range messages {
		if err := mail(p.path, m.ID); err != nil {
			return err
		}
	}
	p.crash(crashAfterPublish)
	return nil
}

// mail appends a line to the file, as sending a mail would.
func mail(path, line string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, line)
	return errors.Join(err, f.Close())
}

// mails returns the lines the mailer wrote.
func mails(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(data))
}

// crashStore stops the process after a command commits, or in the
// transaction storing a reaction's progress, at the points it names.
type crashStore struct {
	store.Store
	crash func(at string)
}

func (s crashStore) Append(ctx context.Context, a store.Append, inline func(context.Context, *sql.Tx, []store.Record) error) ([]store.Record, error) {
	records, err := s.Store.Append(ctx, a, inline)
	if err == nil && a.Outcome != nil {
		switch {
		case a.Outcome.Key == "app/c1":
			s.crash(crashAfterCommit)
		case strings.HasPrefix(a.Writes[0].Stream.ID, "bonus-"):
			s.crash(crashTimerAfterCommit)
		}
	}
	return records, err
}

func (s crashStore) React(ctx context.Context, reactor string, limit int, react store.ReactFunc) (int, int, bool, error) {
	return s.Store.React(ctx, reactor, limit, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		n, write, err := react(ctx, records)
		if write == nil {
			return n, nil, err
		}
		return n, func(ctx context.Context, tx *sql.Tx) error {
			if err := write(ctx, tx); err != nil {
				return err
			}
			s.crash(crashInProgress)
			return nil
		}, err
	})
}

// runCrashChild runs the application as the point at needs, until it
// stops there. It exits with 3 when it does not get there.
func runCrashChild(at string) {
	crash := func(point string) {
		if point == at {
			_ = syscall.Kill(syscall.Getpid(), syscall.SIGKILL)
			select {}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s, err := childStore(ctx, os.Getenv(envCrashDB))
	if err != nil {
		fail(err)
	}
	bonusAfter := time.Hour
	switch at {
	case crashTimerAfterCommit:
		bonusAfter = 0
	case crashUnderLoad:
		bonusAfter = 20 * time.Millisecond
	}
	a := newCrashApp(crashStore{Store: s, crash: crash}, os.Getenv(envCrashMails), bonusAfter, crash)
	switch at {
	case crashAfterCommit:
		_, err = a.deposit.Execute(ctx, withID(depositReq("a", 5), "c1"))
	case crashInAppend:
		if _, err = a.deposit.Execute(ctx, withID(depositReq("a", 10), "c0")); err == nil {
			_, err = a.transfer.Execute(ctx, withID(transferReq("a", "b", 3), "t1"))
		}
	case crashUnderLoad:
		err = runLoad(ctx, a, os.Getenv(envCrashRound), os.Getenv(envCrashLog))
	case crashAfterReaction, crashInProgress, crashTimerAfterCommit, crashAfterPublish:
		if _, err = a.deposit.Execute(ctx, withID(depositReq("a", 5), "c0")); err == nil {
			a.app.Run(ctx)
		}
	default:
		err = fmt.Errorf("no crash point %q", at)
	}
	fmt.Fprintf(os.Stderr, "the process did not stop at %s (err %v)\n", at, err)
	os.Exit(3)
}

// fail ends a child process that could not run the application.
func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(2)
}

// crashed is a database the crash tests share with a child process.
type crashed struct {
	db      *sql.DB
	another func() store.Store
	// dsn is the database's URL, or the SQLite file's path.
	dsn   string
	mails string
	// redisURL and redisPrefix are the Redis server and the prefix of
	// the stores' Signal and Leases, when they are coord/redis's.
	redisURL, redisPrefix string
}

func newCrashed(t *testing.T) *crashed {
	t.Helper()
	c := &crashed{mails: filepath.Join(t.TempDir(), "mails")}
	parts := components(own)
	if onRedis() {
		c.redisURL, c.redisPrefix = redistest.URL(t), redistest.Prefix(t)
		parts = redisComponents(redistest.Client(t), c.redisPrefix)
	}
	switch storeKind() {
	case "sqlite":
		c.dsn = filepath.Join(t.TempDir(), "urdr.db")
		c.db = sqlitetest.Open(t, c.dsn).DB()
		c.another = func() store.Store { return sqlitetest.Open(t, c.dsn) }
	case "mysql":
		c.dsn = mysqltest.DSN(t)
		c.db = mysqlOpen(t, c.dsn)
		c.another = func() store.Store { return mysql.New(c.db, parts.urdrsql()...) }
	default:
		pool := postgrestest.Pool(t)
		u, err := url.Parse(pool.Config().ConnString())
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + pool.Config().ConnConfig.Database
		c.dsn = u.String()
		if onDefault() {
			c.db = stdlib.OpenDBFromPool(pool)
			t.Cleanup(func() { _ = c.db.Close() })
			c.another = func() store.Store { return urdrsql.New(c.db, postgres.Dialect, parts.urdrsql()...) }
		} else {
			c.db = postgres.New(pool).DB()
			c.another = func() store.Store { return postgres.New(pool, parts.postgres()...) }
		}
	}
	// The child process finds the tables made.
	a := c.app(time.Hour)
	if err := a.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.ExecContext(t.Context(), balancesTable); err != nil {
		t.Fatal(err)
	}
	return c
}

// childStore opens the store of a child process on its database.
func childStore(ctx context.Context, dsn string) (store.Store, error) {
	parts := components(own)
	if onRedis() {
		opts, err := redis.ParseURL(os.Getenv(redistest.EnvURL))
		if err != nil {
			return nil, err
		}
		parts = redisComponents(redis.NewClient(opts), os.Getenv(envRedisPrefix))
	}
	switch storeKind() {
	case "sqlite":
		return sqlite.Open(dsn)
	case "mysql":
		c, err := mysql.Connector(dsn)
		if err != nil {
			return nil, err
		}
		return mysql.New(sql.OpenDB(translating{c}), parts.urdrsql()...), nil
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if onDefault() {
		return urdrsql.New(stdlib.OpenDBFromPool(pool), postgres.Dialect, parts.urdrsql()...), nil
	}
	return postgres.New(pool, parts.postgres()...), nil
}

// app is the application in the test's process, as it runs again after
// the child stopped.
func (c *crashed) app(bonusAfter time.Duration) *crashApp {
	return newCrashApp(c.another(), c.mails, bonusAfter, func(string) {})
}

// crash runs a child process until it stops at the point, and fails the
// test unless it was killed there.
func (c *crashed) crash(t *testing.T, at string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envCrashAt+"="+at, envCrashDB+"="+c.dsn, envCrashMails+"="+c.mails, redistest.EnvURL+"="+c.redisURL, envRedisPrefix+"="+c.redisPrefix)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("the child process ended with %v, want it killed at %s:\n%s", err, at, out)
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("the child process ended with %v, want it killed at %s:\n%s", err, at, out)
	}
}

// count runs a query counting rows.
func (c *crashed) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := c.db.QueryRowContext(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// events counts the events of an account.
func (c *crashed) events(t *testing.T, stream string) int {
	t.Helper()
	return c.count(t, `SELECT count(*) FROM urdr_events WHERE stream_type = 'account' AND stream_id = $1`, stream)
}

// outcomes counts the outcomes recorded under a command's key.
func (c *crashed) outcomes(t *testing.T, key string) int {
	t.Helper()
	return c.count(t, `SELECT count(*) FROM urdr_commands WHERE `+keyColumn()+` = $1`, key)
}

// balance is an account's balance in the inline projection (0 without a
// row).
func (c *crashed) balance(t *testing.T, account string) int64 {
	t.Helper()
	var b int64
	err := c.db.QueryRowContext(t.Context(), `SELECT balance FROM balances WHERE account_id = $1`, account).Scan(&b)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	return b
}

// A command that committed before its process stopped, so that its client
// got no response, is replayed when the client sends it again with its
// id: the events, its outcome and the inline projection were stored
// together, and it does not run twice.
func TestACommandCommittedBeforeACrashIsReplayed(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashAfterCommit)

	if got := c.events(t, "a"); got != 1 {
		t.Fatalf("events = %d, want the deposit's", got)
	}
	if c.outcomes(t, "app/c1") != 1 || c.balance(t, "a") != 5 {
		t.Fatalf("outcome recorded %d times, balance %d; want 1 and 5", c.outcomes(t, "app/c1"), c.balance(t, "a"))
	}
	a := c.app(time.Hour)
	res, err := a.deposit.Execute(t.Context(), withID(depositReq("a", 5), "c1"))
	if err != nil {
		t.Fatal(err)
	}
	var position uint64
	if err := c.db.QueryRow(`SELECT position FROM urdr_events WHERE stream_id = 'a'`).Scan(&position); err != nil {
		t.Fatal(err)
	}
	if res.Version != 1 || res.Position != position || res.State.Balance != 5 {
		t.Errorf("result = version %d, position %d, balance %d; want 1, %d, 5", res.Version, res.Position, res.State.Balance, position)
	}
	if c.events(t, "a") != 1 || c.balance(t, "a") != 5 {
		t.Errorf("events, balance = %d, %d after the resend; want 1, 5", c.events(t, "a"), c.balance(t, "a"))
	}
}

// A process stopping inside a command's transaction, on two streams, after
// its events were appended and while the inline projection applied them,
// leaves nothing of it: no events on either stream, no outcome under its
// id, no row of the projection. Sent again, it runs once.
func TestACrashInsideACommandLeavesNothingOfIt(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashInAppend)

	if c.events(t, "a") != 1 || c.events(t, "b") != 0 {
		t.Errorf("events on a, b = %d, %d; want the deposit only", c.events(t, "a"), c.events(t, "b"))
	}
	if got := c.outcomes(t, "app/t1"); got != 0 {
		t.Errorf("the transfer's outcome is recorded %d times, want none", got)
	}
	if c.balance(t, "a") != 10 || c.count(t, `SELECT count(*) FROM balances WHERE account_id = 'b'`) != 0 {
		t.Errorf("balance of a = %d, b has a row: want 10 and no row", c.balance(t, "a"))
	}
	a := c.app(time.Hour)
	for range 2 {
		if _, err := a.transfer.Execute(t.Context(), withID(transferReq("a", "b", 3), "t1")); err != nil {
			t.Fatal(err)
		}
	}
	if c.events(t, "a") != 2 || c.events(t, "b") != 1 || c.balance(t, "a") != 7 || c.balance(t, "b") != 3 {
		t.Errorf("events on a, b = %d, %d, balances %d, %d; want the transfer once: 2, 1, 7, 3",
			c.events(t, "a"), c.events(t, "b"), c.balance(t, "a"), c.balance(t, "b"))
	}
}

// A reaction cut short by its process stopping, after its side effects
// and before its progress is stored, or while it is stored, is reacted to
// again: its external side effect is repeated with the same idempotency
// key, the command it sent runs once, and its timer is set once.
func TestAReactionCutShortByACrashIsReactedToAgain(t *testing.T) {
	t.Parallel()
	for _, at := range []string{crashAfterReaction, crashInProgress} {
		t.Run(at, func(t *testing.T) {
			t.Parallel()
			c := newCrashed(t)
			c.crash(t, at)

			before := mails(t, c.mails)
			if len(before) != 1 || c.events(t, "copy-a") != 1 {
				t.Fatalf("mails %v, copy-a's events %d; want the reaction's", before, c.events(t, "copy-a"))
			}
			if got := c.count(t, `SELECT count(*) FROM urdr_schedule`); got != 0 {
				t.Errorf("scheduled = %d, want nothing stored for the reaction", got)
			}
			a := c.app(time.Hour)
			urdrtest.Run(t, a.app)
			urdrtest.Settle(t, a.app)

			history, err := a.accounts.History(t.Context(), "a", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			key := history.Events[0].IdempotencyKey("receipt")
			if got := mails(t, c.mails); len(got) != 2 || got[0] != key || got[1] != key {
				t.Errorf("mails = %v, want two with the deposit's key %s", got, key)
			}
			if c.events(t, "copy-a") != 1 || c.balance(t, "copy-a") != 5 {
				t.Errorf("copy-a: %d events, balance %d; want the command sent once", c.events(t, "copy-a"), c.balance(t, "copy-a"))
			}
			bonus := timers(t, c.another())["mailer/urdrtest.v1.DepositRequest/bonus/a"]
			if want := fmt.Sprintf("reaction/mailer/%d/2", history.Events[0].Position); bonus.Key != want || c.count(t, `SELECT count(*) FROM urdr_schedule`) != 1 {
				t.Errorf("timer = %+v, want one under %s", bonus, want)
			}
		})
	}
}

// What a relay published before its process stopped, with its position
// not yet stored, is published again with the same ID: at least once.
func TestABatchPublishedBeforeACrashIsPublishedAgain(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashAfterPublish)

	before := mails(t, publishedPath(c.mails))
	if len(before) == 0 {
		t.Fatal("nothing was published before the process stopped")
	}
	if got := c.count(t, `SELECT count(*) FROM urdr_projections WHERE name = 'outbox' AND position > 0`); got != 0 {
		t.Fatalf("the relay's position was stored %d times, want the process stopped before", got)
	}
	a := c.app(time.Hour)
	urdrtest.Run(t, a.app)
	urdrtest.Settle(t, a.app)

	counts := map[string]int{}
	for _, id := range mails(t, publishedPath(c.mails)) {
		counts[id]++
	}
	for _, id := range before {
		if counts[id] != 2 {
			t.Errorf("event %s was published %d times, want again after the crash", id, counts[id])
		}
	}
	if events := countEvents(t, c.db); len(counts) != events {
		t.Errorf("%d events were published, want all %d", len(counts), events)
	}
}

// A timer's command that committed before its process stopped is not run
// again: once the stopped process's claim runs out, the command is
// replayed and cleared; a withdrawal canceling the timer meanwhile leaves
// nothing to run.
func TestATimersCommandCommittedBeforeACrashRunsOnce(t *testing.T) {
	t.Parallel()
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", canceled), func(t *testing.T) {
			t.Parallel()
			c := newCrashed(t)
			c.crash(t, crashTimerAfterCommit)

			if c.events(t, "bonus-a") != 1 || c.count(t, `SELECT count(*) FROM urdr_schedule`) != 1 {
				t.Fatalf("bonus-a's events %d, scheduled %d; want the command run and its timer still set",
					c.events(t, "bonus-a"), c.count(t, `SELECT count(*) FROM urdr_schedule`))
			}
			a := c.app(time.Hour)
			if canceled {
				if _, err := a.withdraw.Execute(t.Context(), withdrawReq("a", 1)); err != nil {
					t.Fatal(err)
				}
			} else {
				// The stopped process's claim runs out.
				if _, err := c.db.ExecContext(t.Context(), `UPDATE urdr_schedule SET retry_at = due_at`); err != nil {
					t.Fatal(err)
				}
			}
			urdrtest.Run(t, a.app)
			urdrtest.Settle(t, a.app)
			eventually(t, "the timer is cleared", func() bool { return c.count(t, `SELECT count(*) FROM urdr_schedule`) == 0 })
			if c.events(t, "bonus-a") != 1 || c.balance(t, "bonus-a") != 1 {
				t.Errorf("bonus-a: %d events, balance %d; want the command run once", c.events(t, "bonus-a"), c.balance(t, "bonus-a"))
			}
		})
	}
}
