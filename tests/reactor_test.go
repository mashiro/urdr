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

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/urdrtest"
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

// passed reports whether the group has passed every shard/seq
// named in token.
func passed(t *testing.T, c urdr.Cell, name, token string) bool {
	t.Helper()
	res, err := c.Passed(t.Context(), v.PassedRequest_builder{Subscriber: name, Token: token}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return res.GetStatus() == v.PassedResponse_STATUS_PASSED
}

// endOf returns the position of the last event that a command wrote.
func endOf(t *testing.T, token string) string {
	t.Helper()
	return tokens.End(t, token)
}

func TestReactorSendsACommandOncePerEventAcrossRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	bonus := urdr.NewAction(f.app, "bonus")
	var calls atomic.Int32
	reacting.OnEvery(bonus, f.accounts, "bonus", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if _, _, err := f.deposit.Send(ctx, r.A, "deposit", depositReq(r.ID, 100)); err != nil {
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
	eventually(t, "the group passes the opening", func() bool { return passed(t, f.cell, "bonus", res.Token) })
	if got := calls.Load(); got != 2 {
		t.Errorf("calls = %d, want 2", got)
	}
	if got := f.balance(t, "1"); got != 100 {
		t.Errorf("balance = %d, want one bonus of 100", got)
	}
	// The error is cleared just after the position is stored.
	eventually(t, "the group clears its error", func() bool { return bonus.Err() == nil })
}

func TestReactorReportsTheErrorItRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	stuck := urdr.NewAction(f.app, "stuck")
	reacting.OnEvery(stuck, f.accounts, "stuck", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		return errors.New("mail server down")
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group reports its error", func() bool { return stuck.Err() != nil })
}

func TestReactorSkipsAnEventItGivesUpOn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	skipper := urdr.NewAction(f.app, "skipper")
	var seen atomic.Int64
	reacting.OnEvery(skipper, f.accounts, "skipper", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.Event.GetDeposited().GetAmount() == 13 {
			return urdr.Skip(errors.New("unlucky"))
		}
		seen.Add(r.Event.GetDeposited().GetAmount())
		return nil
	}, urdr.WithOptionalProcessing())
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
	eventually(t, "the group passes the last event", func() bool { return passed(t, f.cell, "skipper", last.Token) })
	if got := seen.Load(); got != 3 {
		t.Errorf("seen = %d, want 1 + 2", got)
	}
	// The handler decided, so the history of what operators did has no part in it.
	if rs := skips(t, f.cell, "skipper"); len(rs) != 0 {
		t.Errorf("recorded %+v, want nothing", rs)
	}
}

func TestScheduledCommandRunsWhenDue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	const delay = 300 * time.Millisecond
	timer := urdr.NewAction(f.app, "welcome")
	var calls atomic.Int32
	reacting.OnEvery(timer, f.accounts, "late_withdrawal", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if err := f.deposit.Schedule(ctx, r.A, "welcome/"+r.ID, r.RecordedAt.Add(delay), depositReq(r.ID, 1)); err != nil {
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
		n := scheduled(t, f)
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
	r := urdr.NewAction(f.app, "overdraw")
	var rejections atomic.Int32
	reacting.OnEvery(r, f.accounts, "two", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		_, rejected, err := f.withdraw.Send(ctx, re.A, "withdraw", withdrawReq(re.ID, 100))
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
	eventually(t, "the group passes the opening", func() bool { return passed(t, f.cell, "overdraw", res.Token) })
	if got := rejections.Load(); got != 1 {
		t.Errorf("rejections = %d, want 1", got)
	}
}

func TestAClientCannotTakeTheIDOfACommandAReactionSends(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	bonus := urdr.NewAction(f.app, "bonus")
	reacting.OnEvery(bonus, f.accounts, "bonus", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		_, _, err := f.deposit.Send(ctx, re.A, "deposit", depositReq(re.ID, 100))
		return err
	})
	f.migrate(t)

	// Before the group runs, a client uses the id the reaction would get.
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"urdr/bonus/1/1", fmt.Sprintf("bonus/%s/1", endOf(t, res.Token))} {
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
	r := urdr.NewAction(f.app, "two")
	var second atomic.Int32
	reacting.OnEvery(r, f.accounts, "one", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		return urdr.Skip(errors.New("not mine"))
	}, urdr.WithOptionalProcessing())
	reacting.OnEvery(r, f.accounts, "two", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		second.Add(1)
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the deposit", func() bool { return passed(t, f.cell, "two", res.Token) })
	if second.Load() != 1 {
		t.Errorf("the second handler ran %d times, want 1", second.Load())
	}
}

func TestAScheduledCommandThatIsRejectedIsCleared(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	timer := urdr.NewAction(f.app, "late_withdrawal")
	reacting.OnEvery(timer, f.accounts, "late_withdrawal", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		return f.withdraw.Schedule(ctx, re.A, "late/"+re.ID, re.RecordedAt, withdrawReq(re.ID, 100))
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if n := scheduled(t, f); n != 0 {
		t.Fatalf("rejected withdrawal still scheduled: %d", n)
	}
}

func TestAReactorResumesWhereItStoppedInANewProcess(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var first atomic.Int32
	reacting.OnEvery(urdr.NewAction(f.app, "counter"), f.accounts, "counter", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		first.Add(1)
		return nil
	})
	f.migrate(t)
	stop := run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first process passes the deposit", func() bool { return passed(t, f.cell, "counter", res.Token) })
	stop()

	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var second atomic.Int32
	reacting.OnEvery(urdr.NewAction(app, "counter"), accounts, "counter", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		second.Add(1)
		return nil
	})
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	run(t, app)
	res, err = deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the second process passes the next deposit", func() bool { return passed(t, f.cell, "counter", res.Token) })
	if first.Load() != 1 || second.Load() != 1 {
		t.Errorf("reactions: first process %d, second %d; want 1 each", first.Load(), second.Load())
	}
}

// A reaction that takes long (an external call) after scheduling a command
// holds up neither commands nor other followers: nothing is written for it
// until it ends.
func TestASlowReactionHoldsUpNothingElse(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	release := make(chan struct{})
	var started atomic.Bool
	slow := urdr.NewAction(f.app, "slow")
	reacting.OnEvery(slow, f.accounts, "slow", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		if err := f.deposit.Schedule(ctx, r.A, "later/"+r.ID, time.Now().Add(time.Hour), depositReq(r.ID, 1)); err != nil {
			return err
		}
		started.Store(true)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	ledger := urdr.NewView(f.app, "ledger")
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

func TestReactToHandlesOnlyItsEvent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	deposits := urdr.NewAction(f.app, "deposits")
	var got atomic.Int64
	urdr.On(deposits, f.accounts, (*testv1.AccountEvent).GetDeposited, "deposits/deposited",
		func(_ context.Context, _ urdr.ActionContext, d *testv1.Deposited) error {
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
func TestAFailedGrantAcknowledgesEarlierReactions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	// Stored before the group runs, so that it reads them in one batch.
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
	reacting.OnEvery(urdr.NewAction(f.app, "counter"), f.accounts, "counter", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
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
	eventually(t, "the group passes the deposits", func() bool { return passed(t, f.cell, "counter", last) })
	mu.Lock()
	defer mu.Unlock()
	want := map[int64]int{1: 1, 2: 1, 3: 1, 4: 2, 5: 1}
	if !maps.Equal(calls, want) {
		t.Errorf("reactions by deposit = %v, want %v", calls, want)
	}
}

// A handler that returned nil has handled its event, also while the process stops.
func TestStoppingAcknowledgesOnlyWhatIsHandled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	// Stored before the group runs, so that it reads them in one batch.
	written := map[int64]string{}
	for i := range 5 {
		res, err := f.deposit.Execute(ctx, depositReq("1", int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		written[int64(i+1)] = res.Token
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	calls := map[int64]int{}
	reacting.OnEvery(urdr.NewAction(f.app, "counter"), f.accounts, "counter", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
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
	if !passed(t, f.cell, "counter", written[3]) {
		t.Error("a deposit reacted to is not recorded")
	}
	if passed(t, f.cell, "counter", written[4]) {
		t.Error("a deposit not reacted to is recorded")
	}
}
