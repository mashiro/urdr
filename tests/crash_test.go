//go:build unix

package urdr_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// The tests in this file run the application in a child process (this
// test binary again) and stop it with SIGKILL at a point where urdr's
// guarantees are at stake, then check what the database holds and what
// the application does when it runs again.

// Variables a child process reads: the point it stops at, its database, and the file its mailer writes to.
const (
	envCrashAt    = "URDR_CRASH_AT"
	envCrashDB    = "URDR_CRASH_DB"
	envCrashMails = "URDR_CRASH_MAILS"
)

// The points a child process stops at.
const (
	// After a command with the id c1 commits, before it returns.
	crashAfterCommit = "after-commit"
	// Before sending the two-stream decision.
	crashInAppend = "in-append"
	// After the mailer's reaction did everything, before its progress is
	// stored.
	crashAfterReaction = "after-reaction"
	// After setting the timer, before acknowledging delivery.
	crashInProgress = "in-progress"
	// After the Cell confirms Ack, before the worker forgets the steps.
	crashAfterAck = "after-ack"
	// After a bonus timer's command commits, before it is cleared.
	crashTimerAfterCommit = "timer-after-commit"
	// After the relay's Publisher took a batch, before the relay's
	// cursor is stored.
	crashAfterPublish = "after-publish"
)

func TestMain(m *testing.M) {
	// Restart tests must allow outstanding delivery grants to expire.
	urdrtest.SettleTimeout = 90 * time.Second
	if at := os.Getenv(envCrashAt); at != "" {
		runCrashChild(at)
		return
	}
	os.Exit(m.Run())
}

// crashApp is the application the crash tests run: accounts, with the
// a mailer reacting to each deposit on an
// account named without a dash by depositing as much on copy-<id> (a
// command it sends), mailing a receipt (a line in a file, outside the
// database), mailing a notice as a step (a line in another file) and
// setting a timer to deposit 1 on bonus-<id> (later, unless bonusAfter
// is 0); a withdrawal cancels the timer. A relay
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
func newCrashApp(s urdr.Cell, mails string, bonusAfter time.Duration, crash func(at string)) *crashApp {
	app := urdr.New(s)
	a := &crashApp{app: app, accounts: urdr.NewStream[Account, *testv1.AccountEvent](app, "account")}
	a.deposit = urdr.NewCommand(a.accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	a.withdraw = urdr.NewCommand(a.accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw,
		urdr.WithCommandID((*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId), urdr.WithTargetRules[*testv1.WithdrawRequest]("test"))
	a.transfer = urdr.NewCommand2(a.accounts, (*testv1.TransferRequest).GetFromId, a.accounts, (*testv1.TransferRequest).GetToId, transfer,
		urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId), urdr.WithTargetRules[*testv1.TransferRequest]("test"))
	reacting.OnEvery(urdr.NewAction(app, "mailer"), a.accounts, "mailer", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if strings.Contains(r.ID, "-") {
			return nil
		}
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Deposited_case:
			amount := r.Event.GetDeposited().GetAmount()
			if _, _, err := a.deposit.Send(ctx, r.A, "deposit", depositReq("copy-"+r.ID, amount)); err != nil {
				return err
			}
			if err := mail(mails, r.IdempotencyKey("receipt")); err != nil {
				return err
			}
			// The same as a step, which is recorded once it is done.
			if err := urdr.Step(ctx, r.A, "notice", func(context.Context) error {
				return mail(noticesPath(mails), r.IdempotencyKey("notice"))
			}); err != nil {
				return err
			}
			if err := a.deposit.Schedule(ctx, r.A, "bonus/"+r.ID, r.RecordedAt.Add(bonusAfter), depositReq("bonus-"+r.ID, 1)); err != nil {
				return err
			}
			crash(crashAfterReaction)
		case testv1.AccountEvent_Withdrawn_case:
			return a.deposit.Cancel(ctx, r.A, "bonus/"+r.ID)
		case testv1.AccountEvent_Opened_case, testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	// The auditor takes the deposits alone: the other events its process
	// appended it passes without a round.
	urdr.On(urdr.NewAction(app, "auditor"), a.accounts, (*testv1.AccountEvent).GetDeposited, "auditor/deposited",
		func(_ context.Context, r urdr.ActionContext, _ *testv1.Deposited) error {
			return mail(auditsPath(mails), r.Position())
		})
	urdr.Publish(urdr.NewRelay(app, "outbox", filePublisher{path: publishedPath(mails), crash: crash}), a.accounts)
	return a
}

// noticesPath is the file the mailer's step writes to, beside the
// mailer's.
func noticesPath(mails string) string { return mails + ".notices" }

// auditsPath is the file the auditor writes to, beside the mailer's.
func auditsPath(mails string) string { return mails + ".audits" }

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

// crashCell kills the child process at a protocol boundary. The database stays,
// and the test goes on with it.
type crashCell struct {
	urdr.Cell
	crash func(string)
}

func (s crashCell) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if len(r.GetDecisions()) == 2 {
		s.crash(crashInAppend)
	}
	return s.Cell.CommitAtomic(ctx, r)
}

func (s crashCell) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	out, err := s.Cell.CommitDecision(ctx, r)
	if err == nil {
		if r.GetCommandId() == "app/c1" {
			s.crash(crashAfterCommit)
		}
		if strings.HasPrefix(r.GetStreamId(), "bonus-") {
			s.crash(crashTimerAfterCommit)
		}
	}
	return out, err
}

func (s crashCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if r.GetSubscriber() == "mailer" {
		s.crash(crashInProgress)
	}
	out, err := s.Cell.Ack(ctx, r)
	if err == nil && r.GetSubscriber() == "mailer" {
		s.crash(crashAfterAck)
	}
	return out, err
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
	s, err := openCrashed(ctx, os.Getenv(envCrashDB))
	if err != nil {
		fail(err)
	}
	if at == crashBeforeCellAck {
		c := s
		f, _ := crashCellApp(&beforeAck{Cell: c, crash: crash}, os.Getenv(envCrashMails))
		f.app.Run(ctx)
		fail(ctx.Err())
		return
	}

	bonusAfter := time.Hour
	switch at {
	case crashTimerAfterCommit:
		bonusAfter = 0
	case crashUnderLoad:
		bonusAfter = 20 * time.Millisecond
	}
	a := newCrashApp(crashCell{Cell: s, crash: crash}, os.Getenv(envCrashMails), bonusAfter, crash)
	switch at {
	case crashAfterCommit:
		_, err = a.deposit.Execute(ctx, withID(depositReq("a", 5), "c1"))
	case crashInAppend:
		if _, err = a.deposit.Execute(ctx, withID(depositReq("a", 10), "c0")); err == nil {
			_, err = a.transfer.Execute(ctx, withID(transferReq("a", "b", 3), "t1"))
		}
	case crashUnderLoad:
		err = runLoad(ctx, a, os.Getenv(envCrashRound), os.Getenv(envCrashLog))
	case crashAfterReaction, crashInProgress, crashAfterAck, crashTimerAfterCommit, crashAfterPublish:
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

// openCrashed opens the database of a crash test, in the test and in its child
// process. dsn names a domain on FoundationDB.
func openCrashed(ctx context.Context, dsn string) (urdr.Cell, error) {
	if os.Getenv("URDR_TEST_CELL") == "foundationdb" {
		return foundationdb.OpenDomain(os.Getenv("URDR_TEST_FDB_CLUSTER_FILE"), dsn, dsn, 4)
	}
	return postgres.Driver{Options: []postgres.Option{postgres.WithShards(4)}}.Open(ctx, dsn)
}

// crashed is a database the crash tests share with a child process.
type crashed struct {
	cell  urdr.Cell
	dsn   string
	mails string
}

func newCrashed(t *testing.T) *crashed {
	t.Helper()
	var dsn string
	switch os.Getenv("URDR_TEST_CELL") {
	case "memory":
		t.Skip("a Cell in memory ends with its process")
	case "foundationdb":
		dsn = "test-" + rand.Text()
	default:
		dsn = postgrestest.Pool(t).Config().ConnString()
	}
	cell, err := openCrashed(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cell.Close(); err != nil {
			t.Error(err)
		}
	})
	c := &crashed{cell: cell, dsn: dsn,
		mails: filepath.Join(t.TempDir(), "mails"),
	}
	// The child process finds the tables made.
	a := c.app(time.Hour)
	if err := a.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// app is the application in the test's process, as it runs again after
// the child stopped.
func (c *crashed) app(bonusAfter time.Duration) *crashApp {
	return newCrashApp(c.cell, c.mails, bonusAfter, func(string) {})
}

// crash runs a child process until it stops at the point, and fails the
// test unless it was killed there.
func (c *crashed) crash(t *testing.T, at string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envCrashAt+"="+at, envCrashDB+"="+c.dsn, envCrashMails+"="+c.mails)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("the child process ended with %v, want it killed at %s:\n%s", err, at, out)
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("the child process ended with %v, want it killed at %s:\n%s", err, at, out)
	}
}

func (c *crashed) events(t *testing.T, id string) int {
	t.Helper()
	_, n, err := c.app(time.Hour).accounts.StateAt(t.Context(), id, 0)
	if err != nil {
		t.Fatal(err)
	}
	return int(n)
}

func countState(t *testing.T, c urdr.Cell, prefix string) int {
	t.Helper()
	n := 0
	for j := range c.Shards() {
		if err := cellstate.Walk(t.Context(), c, j, prefix, func(*v.StateEntry) error { n++; return nil }); err != nil {
			t.Fatal(err)
		}
	}
	return n
}

func (c *crashed) balance(t *testing.T, id string) int64 {
	t.Helper()
	return accountBalance(t, c.cell, id)
}

// A command that committed before its process stopped, so that its client
// got no response, is replayed when the client sends it again with its
// id: the events and outcome were stored
// together, and it does not run twice.
func TestACommandCommittedBeforeACrashIsReplayed(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashAfterCommit)

	if got := c.events(t, "a"); got != 1 {
		t.Fatalf("events = %d, want the deposit's", got)
	}
	if c.balance(t, "a") != 5 {
		t.Fatal("missing committed deposit")
	}
	a := c.app(time.Hour)
	res, err := a.deposit.Execute(t.Context(), withID(depositReq("a", 5), "c1"))
	if err != nil {
		t.Fatal(err)
	}
	history, err := a.accounts.History(t.Context(), "a", 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	wantTok := history.Events[0].Position
	if res.Version != 1 || endOf(t, res.Token) != wantTok || res.State.Balance != 5 {
		t.Errorf("result = version %d, token %q, balance %d; want 1, %q, 5", res.Version, endOf(t, res.Token), res.State.Balance, wantTok)
	}
	if c.events(t, "a") != 1 || c.balance(t, "a") != 5 {
		t.Errorf("events, balance = %d, %d after the resend; want 1, 5", c.events(t, "a"), c.balance(t, "a"))
	}
}

// Killing a client before it sends an atomic decision leaves both streams unchanged.
func TestACrashInsideACommandLeavesNothingOfIt(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashInAppend)

	if c.events(t, "a") != 1 || c.events(t, "b") != 0 {
		t.Errorf("events on a, b = %d, %d; want the deposit only", c.events(t, "a"), c.events(t, "b"))
	}
	if c.balance(t, "a") != 10 || c.events(t, "b") != 0 {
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

func TestRestartForgetsStepsAfterConfirmedAck(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashAfterAck)
	if got := countState(t, c.cell, "step/"); got != 1 {
		t.Fatalf("recorded steps at crash = %d, want 1", got)
	}
	a := c.app(time.Hour)
	urdrtest.Run(t, a.app)
	urdrtest.Settle(t, a.app)
	eventually(t, "the acknowledged step is removed", func() bool {
		return countState(t, c.cell, "step/") == 0
	})
	if got := len(mails(t, c.mails)); got != 1 {
		t.Errorf("receipt count after restart = %d, want 1", got)
	}
}

// A reaction cut short by its process stopping, after its side effects
// and before its progress is stored, or while it is stored, is reacted to
// again: its external side effect is repeated with the same idempotency
// key, the one it did as a step is not, the command it sent runs once,
// and its timer is set once.
func TestAReactionCutShortByACrashIsReactedToAgain(t *testing.T) {
	t.Parallel()
	for _, at := range []string{crashAfterReaction, crashInProgress} {
		t.Run(at, func(t *testing.T) {
			t.Parallel()
			reactionCutShort(t, newCrashed(t), at)
		})
	}
}

func reactionCutShort(t *testing.T, c *crashed, at string) {
	t.Helper()
	c.crash(t, at)

	before := mails(t, c.mails)
	if len(before) != 1 || c.events(t, "copy-a") != 1 {
		t.Fatalf("mails %v, copy-a's events %d; want the reaction's", before, c.events(t, "copy-a"))
	}
	if got := len(timers(t, c.cell)); got != 0 && at == crashAfterReaction {
		t.Errorf("scheduled = %d, want nothing stored for the reaction", got)
	}
	// The step is recorded, though the reaction's progress is not.
	if notices, steps := mails(t, noticesPath(c.mails)), countState(t, c.cell, "step/"); len(notices) != 1 || steps != 1 {
		t.Fatalf("notices %v and %d steps recorded, want the reaction's one step", notices, steps)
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
	// The step is not done again, and is forgotten with the progress.
	if got := mails(t, noticesPath(c.mails)); len(got) != 1 || got[0] != history.Events[0].IdempotencyKey("notice") {
		t.Errorf("notices = %v, want the one the step sent before the crash", got)
	}
	if got := countState(t, c.cell, "step/"); got != 0 {
		t.Errorf("%d steps are recorded once the reaction succeeded, want none", got)
	}
	bonus := timers(t, c.cell)["mailer/urdrtest.v1.DepositRequest/bonus/a"]
	if want := cellstate.TimerOperation(cellstate.NameMessage(bonus.Timer), history.Events[0].Position); bonus.Key != want || len(timers(t, c.cell)) != 1 {
		t.Errorf("timer = %+v, want one under %s", bonus, want)
	}
}

// What a relay published before its process stopped, with its cursor
// not yet stored, is published again with the same ID: at least once.
func TestABatchPublishedBeforeACrashIsPublishedAgain(t *testing.T) {
	t.Parallel()
	c := newCrashed(t)
	c.crash(t, crashAfterPublish)

	before := mails(t, publishedPath(c.mails))
	if len(before) == 0 {
		t.Fatal("nothing was published before the process stopped")
	}
	ps, err := c.cell.SubscriberProgress(t.Context(), []string{"outbox"})
	if err != nil || len(ps) != 1 || ps[0].Behind != ps[0].TotalEvents {
		t.Fatal(ps, err)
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
	if events := countEvents(t, c.cell); len(counts) != events {
		t.Errorf("%d events were published, want all %d", len(counts), events)
	}
}

// A timer's command that committed before its process stopped is not run
// again: once the stopped process's lease runs out, another attempt finds the
// recorded decision and ends the firing. A withdrawal that cancels the timer
// meanwhile comes too late and changes nothing.
func TestATimersCommandCommittedBeforeACrashRunsOnce(t *testing.T) {
	t.Parallel()
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", canceled), func(t *testing.T) {
			t.Parallel()
			timersCommandRunsOnce(t, newCrashed(t), canceled)
		})
	}
}

func timersCommandRunsOnce(t *testing.T, c *crashed, canceled bool) {
	t.Helper()
	started := time.Now()
	c.crash(t, crashTimerAfterCommit)

	pending := firings(t, c.cell)
	if c.events(t, "bonus-a") != 1 || len(pending) != 1 || len(timers(t, c.cell)) != 0 {
		t.Fatalf("bonus-a's events %d, firing %d; want the command run and its firing not ended",
			c.events(t, "bonus-a"), len(pending))
	}
	a := c.app(time.Hour)
	if canceled {
		if _, err := a.withdraw.Execute(t.Context(), withdrawReq("a", 1)); err != nil {
			t.Fatal(err)
		}
	}
	expireLease(t, c.cell, pending[0], started)
	urdrtest.Run(t, a.app)
	urdrtest.Settle(t, a.app)
	eventually(t, "the firing ends", func() bool { return len(firings(t, c.cell)) == 0 })
	if c.events(t, "bonus-a") != 1 || c.balance(t, "bonus-a") != 1 {
		t.Errorf("bonus-a: %d events, balance %d; want the command run once", c.events(t, "bonus-a"), c.balance(t, "bonus-a"))
	}
}

// expireLease ends the lease of the stopped process now instead of in a minute,
// as that process could have done with the version that it holds.
func expireLease(t *testing.T, c urdr.Cell, sc store.Scheduled, started time.Time) {
	t.Helper()
	ctx := t.Context()
	if taken := sc.Next.Add(-cellstate.FiringLease); taken.Before(started) || taken.After(time.Now()) {
		t.Fatalf("the lease ends at %v, want a minute after the attempt", sc.Next)
	}
	name := cellstate.NameMessage(sc.Timer)
	var version uint64
	if err := cellstate.Walk(ctx, c, cellstate.TimerShard(c.Shards(), name), cellstate.TimerPrefix, func(e *v.StateEntry) error {
		if strings.HasSuffix(e.GetKey(), "/firing/"+sc.Key) {
			version = e.GetVersion()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: name, Settle: v.TimerFiring_builder{
		OperationId: sc.Key, Version: version, RetryAt: timestamppb.Now(),
	}.Build()}.Build()); err != nil {
		t.Fatal(err)
	}
}
