package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// eventually fails the test unless cond holds within ten seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// passed reports whether the reactor has passed every shard/seq
// named in token.
func passed(t *testing.T, db *pgxpool.Pool, name, token string) bool {
	t.Helper()
	keys, err := store.ParseToken(token)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		var seq uint64
		err := db.QueryRow(t.Context(), `SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2`, name, k.Shard).Scan(&seq)
		if errors.Is(err, pgx.ErrNoRows) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		if seq < k.Seq {
			return false
		}
	}
	return true
}

func TestReactorSendsACommandOncePerEventAcrossRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	bonus := urdr.NewReactor(f.app, "bonus")
	var calls atomic.Int32
	urdr.React(bonus, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if _, _, err := f.deposit.Send(ctx, r, depositReq(r.ID, 100)); err != nil {
				return err
			}
			if calls.Add(1) == 1 {
				return errors.New("crashed after sending")
			}
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case,
			testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the opening", func() bool { return passed(t, f.db, "bonus", res.Token) })
	if got := calls.Load(); got != 2 {
		t.Errorf("calls = %d, want 2", got)
	}
	if got := f.balance(t, "1"); got != 100 {
		t.Errorf("balance = %d, want one bonus of 100", got)
	}
	// The error is cleared just after the position is stored.
	eventually(t, "the reactor clears its error", func() bool { return bonus.Err() == nil })
}

func TestReactorReportsTheErrorItRetries(t *testing.T) {
	accountApps(t, testReactorReportsTheErrorItRetries)
}

func testReactorReportsTheErrorItRetries(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	stuck := urdr.NewReactor(f.app, "stuck")
	urdr.React(stuck, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return errors.New("mail server down")
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor reports its error", func() bool { return stuck.Err() != nil })
}

func TestReactorSkipsAnEventItGivesUpOn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	skipper := urdr.NewReactor(f.app, "skipper")
	var seen atomic.Int64
	urdr.React(skipper, f.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.GetDeposited().GetAmount() == 13 {
			return urdr.Skip(errors.New("unlucky"))
		}
		seen.Add(r.Event.GetDeposited().GetAmount())
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	var last urdr.Result[Account]
	for _, amount := range []int64{1, 13, 2} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		last = res
	}
	eventually(t, "the reactor passes the last event", func() bool { return passed(t, f.db, "skipper", last.Token) })
	if got := seen.Load(); got != 3 {
		t.Errorf("seen = %d, want 1 + 2", got)
	}
	var reason string
	if err := f.db.QueryRow(ctx, `SELECT error FROM urdr_skipped WHERE name = 'skipper'`).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != "unlucky" {
		t.Errorf("skipped because %q, want unlucky", reason)
	}
}

func TestScheduledCommandRunsWhenDue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	const delay = 300 * time.Millisecond
	timer := urdr.NewReactor(f.app, "welcome")
	var calls atomic.Int32
	urdr.React(timer, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if err := f.deposit.Schedule(ctx, r, "welcome/"+r.ID, r.RecordedAt.Add(delay), depositReq(r.ID, 1)); err != nil {
				return err
			}
			// The schedule rolls back with the failed reaction.
			if calls.Add(1) == 1 {
				return errors.New("crashed after scheduling")
			}
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case,
			testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	opened := time.Now()
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the deposit is made", func() bool { return f.balance(t, "1") > 0 })
	if elapsed := time.Since(opened); elapsed < delay-50*time.Millisecond {
		t.Errorf("the deposit came after %v, before it was due", elapsed)
	}
	eventually(t, "the schedule is cleared", func() bool {
		var n int
		if err := f.db.QueryRow(ctx, `SELECT count(*) FROM urdr_schedule`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 0
	})
	if got := f.balance(t, "1"); got != 1 {
		t.Errorf("balance = %d, want 1", got)
	}
}

func TestBindingAMessageTypeTwicePanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	defer func() {
		if recover() == nil {
			t.Error("binding DepositRequest a second time did not panic")
		}
	}()
	urdr.NewCommand(f.accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
}

func TestAReactionMovesOnWhenTheCommandItSendsIsRejected(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	r := urdr.NewReactor(f.app, "overdraw")
	var rejections atomic.Int32
	urdr.React(r, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		_, rejected, err := f.withdraw.Send(ctx, re, withdrawReq(re.ID, 100))
		if err != nil {
			return err
		}
		if rejected != nil {
			rejections.Add(1)
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the opening", func() bool { return passed(t, f.db, "overdraw", res.Token) })
	if got := rejections.Load(); got != 1 {
		t.Errorf("rejections = %d, want 1", got)
	}
}

func TestAClientCannotTakeTheIDOfACommandAReactionSends(t *testing.T) {
	accountApps(t, testAClientCannotTakeTheIDOfACommandAReactionSends)
}

func testAClientCannotTakeTheIDOfACommandAReactionSends(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	bonus := urdr.NewReactor(f.app, "bonus")
	urdr.React(bonus, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		_, _, err := f.deposit.Send(ctx, re, depositReq(re.ID, 100))
		return err
	})
	f.migrate(t)

	// Before the reactor runs, a client uses the id the reaction would get.
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"urdr/bonus/1/1", fmt.Sprintf("bonus/%s/1", res.Token)} {
		if _, err := f.withdraw.Execute(ctx, withID(withdrawReq("2", 1), id)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("client command %q: %v", id, err)
		}
	}
	run(t, f.app)
	eventually(t, "the bonus is paid", func() bool { return f.balance(t, "1") == 100 })
}

func TestASkipLeavesTheOtherHandlersOfTheEventRunning(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	r := urdr.NewReactor(f.app, "two")
	var second atomic.Int32
	urdr.React(r, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return urdr.Skip(errors.New("not mine"))
	})
	urdr.React(r, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		second.Add(1)
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the deposit", func() bool { return passed(t, f.db, "two", res.Token) })
	if second.Load() != 1 {
		t.Errorf("the second handler ran %d times, want 1", second.Load())
	}
}

func TestAScheduledCommandThatIsRejectedIsCleared(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	timer := urdr.NewReactor(f.app, "late_withdrawal")
	urdr.React(timer, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		return f.withdraw.Schedule(ctx, re, "late/"+re.ID, re.RecordedAt, withdrawReq(re.ID, 100))
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the rejected withdrawal is cleared", func() bool {
		var scheduled, decided int
		if err := f.db.QueryRow(ctx, `SELECT (SELECT count(*) FROM urdr_schedule), (SELECT count(*) FROM urdr_commands WHERE rejection IS NOT NULL)`).Scan(&scheduled, &decided); err != nil {
			t.Fatal(err)
		}
		return scheduled == 0 && decided == 1
	})
}

func TestAReactorResumesWhereItStoppedInANewProcess(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var first atomic.Int32
	urdr.React(urdr.NewReactor(f.app, "counter"), f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		first.Add(1)
		return nil
	})
	f.migrate(t)
	stop := run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first process passes the deposit", func() bool { return passed(t, f.db, "counter", res.Token) })
	stop()

	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var second atomic.Int32
	urdr.React(urdr.NewReactor(app, "counter"), accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		second.Add(1)
		return nil
	})
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	run(t, app)
	res, err = deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the second process passes the next deposit", func() bool { return passed(t, f.db, "counter", res.Token) })
	if first.Load() != 1 || second.Load() != 1 {
		t.Errorf("reactions: first process %d, second %d; want 1 each", first.Load(), second.Load())
	}
}

// A reaction that takes long (an external call) after scheduling a command
// holds up neither commands nor other followers: nothing is written for it
// until it ends.
func TestASlowReactionHoldsUpNothingElse(t *testing.T) {
	accountApps(t, testASlowReactionHoldsUpNothingElse)
}

func testASlowReactionHoldsUpNothingElse(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	release := make(chan struct{})
	var started atomic.Bool
	slow := urdr.NewReactor(f.app, "slow")
	urdr.React(slow, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		if err := f.deposit.Schedule(ctx, r, "later/"+r.ID, time.Now().Add(time.Hour), depositReq(r.ID, 1)); err != nil {
			return err
		}
		started.Store(true)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	ledger := urdr.NewReactor(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, ledgerWriter(f.db))
	f.migrate(t, ledgerTable)
	run(t, f.app)
	defer close(release)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reaction is under way", started.Load)
	short, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	res, err := f.deposit.Execute(short, depositReq("2", 5))
	if err != nil {
		t.Fatalf("a command during the reaction: %v", err)
	}
	if err := ledger.Await(short, res.Token); err != nil {
		t.Fatalf("the ledger during the reaction: %v", err)
	}
}

// Retrying a skipped event runs the reaction with nothing written too, so a
// slow one holds up no command.
func TestASlowRetriedReactionHoldsUpNothingElse(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var retrying atomic.Bool
	release := make(chan struct{})
	started := make(chan struct{})
	slow := urdr.NewReactor(f.app, "slow")
	urdr.React(slow, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.ID != "1" {
			return nil
		}
		if !retrying.Load() {
			return urdr.Skip(errors.New("later"))
		}
		if err := f.deposit.Schedule(ctx, r, "later/"+r.ID, time.Now().Add(time.Hour), depositReq(r.ID, 1)); err != nil {
			return err
		}
		close(started)
		<-release
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor skips the event", func() bool { return passed(t, f.db, "slow", res.Token) })

	retrying.Store(true)
	done := make(chan error, 1)
	go func() { done <- slow.Retry(ctx, res.Token) }()
	<-started
	short, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := f.deposit.Execute(short, depositReq("2", 5)); err != nil {
		t.Errorf("a command during the retried reaction: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var scheduled int
	if err := f.db.QueryRow(ctx, `SELECT count(*) FROM urdr_schedule`).Scan(&scheduled); err != nil {
		t.Fatal(err)
	}
	if scheduled != 1 {
		t.Errorf("scheduled = %d, want the retried reaction's command", scheduled)
	}
}

// Two retries of the same skipped event at once react to it once.
func TestConcurrentRetriesReactOnce(t *testing.T) { accountApps(t, testConcurrentRetriesReactOnce) }

func testConcurrentRetriesReactOnce(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var retrying atomic.Bool
	var reactions atomic.Int32
	r := urdr.NewReactor(f.app, "once", urdr.WithWorkers(2))
	urdr.React(r, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		if !retrying.Load() {
			return urdr.Skip(errors.New("later"))
		}
		reactions.Add(1)
		time.Sleep(100 * time.Millisecond)
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor skips the event", func() bool {
		skipped, _, err := r.Skipped(ctx, "", 100)
		return err == nil && len(skipped) == 1
	})

	retrying.Store(true)
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- r.Retry(ctx, res.Token) }()
	}
	var ok, notFound int
	for range 2 {
		err := <-errs
		switch {
		case err == nil:
			ok++
		case connect.CodeOf(err) == connect.CodeNotFound:
			notFound++
		default:
			t.Fatal(err)
		}
	}
	if ok != 1 || notFound != 1 || reactions.Load() != 1 {
		t.Errorf("retries: %d succeeded, %d not found, %d reactions; want 1, 1, 1", ok, notFound, reactions.Load())
	}
	s, err := f.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range s.Reactors {
		if p.Skipped != 0 {
			t.Errorf("%s skipped %d, want none left", p.Name, p.Skipped)
		}
	}
}

func TestReactToHandlesOnlyItsEvent(t *testing.T) { accountApps(t, testReactToHandlesOnlyItsEvent) }

func testReactToHandlesOnlyItsEvent(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	deposits := urdr.NewReactor(f.app, "deposits")
	var got atomic.Int64
	urdr.ReactTo(deposits, f.accounts, (*testv1.AccountEvent).GetDeposited,
		func(_ context.Context, _ urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			got.Add(d.GetAmount())
			return nil
		})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 7))
	if err != nil {
		t.Fatal(err)
	}
	if err := deposits.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	if got.Load() != 7 {
		t.Errorf("reacted to deposits of %d, want 7", got.Load())
	}
}

// A batch's reactions before a failing one are recorded with it, so that
// retrying the failing reaction does not repeat them.
func TestReactionsBeforeAFailingOneAreNotRepeated(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	// Stored before the reactor runs, so that it reads them in one batch.
	var last string
	for i := range 5 {
		res, err := f.deposit.Execute(ctx, depositReq("1", int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		last = res.Token
	}
	var mu sync.Mutex
	calls := map[int64]int{}
	urdr.React(urdr.NewReactor(f.app, "counter"), f.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		amount := r.Event.GetDeposited().GetAmount()
		mu.Lock()
		defer mu.Unlock()
		calls[amount]++
		if amount == 4 && calls[amount] == 1 {
			return errors.New("failed once")
		}
		return nil
	})
	run(t, f.app)
	eventually(t, "the reactor passes the deposits", func() bool { return passed(t, f.db, "counter", last) })
	mu.Lock()
	defer mu.Unlock()
	want := map[int64]int{1: 1, 2: 1, 3: 1, 4: 2, 5: 1}
	if !maps.Equal(calls, want) {
		t.Errorf("reactions by deposit = %v, want %v", calls, want)
	}
}

func TestStoppingRecordsTheReactionsDoneAndBeginsNoMore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	// Stored before the reactor runs, so that it reads them in one batch.
	tokens := map[int64]string{}
	for i := range 5 {
		res, err := f.deposit.Execute(ctx, depositReq("1", int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		tokens[int64(i+1)] = res.Token
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	calls := map[int64]int{}
	urdr.React(urdr.NewReactor(f.app, "counter"), f.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		amount := r.Event.GetDeposited().GetAmount()
		mu.Lock()
		defer mu.Unlock()
		calls[amount]++
		if amount == 3 {
			cancel() // the process stops while reacting to it
		}
		return nil
	})
	done := make(chan struct{})
	go func() {
		f.app.Run(runCtx)
		close(done)
	}()
	<-done
	mu.Lock()
	defer mu.Unlock()
	want := map[int64]int{1: 1, 2: 1, 3: 1}
	if !maps.Equal(calls, want) {
		t.Errorf("reactions by deposit = %v, want %v", calls, want)
	}
	if !passed(t, f.db, "counter", tokens[3]) {
		t.Error("the reactions done before stopping are not recorded")
	}
	if passed(t, f.db, "counter", tokens[4]) {
		t.Error("a deposit not reacted to is recorded")
	}
}
