package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// welcome is a process manager tested without a database: on an opened
// account it deposits a bonus, or closes the account when the bonus is
// rejected, and sets a timer to withdraw a fee; a withdrawal cancels the
// timer; a deposit of nothing is given up on.
type welcome struct {
	reactor  *urdr.Action
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
}

var feeDue = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newWelcome() welcome {
	app := urdr.New(urdrtest.NewCluster()) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	withdraw := urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw, urdr.WithTargetRules[*testv1.WithdrawRequest]("test"))
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount, urdr.WithTargetRules[*testv1.OpenRequest]("test"),
		urdr.WithNewID[*testv1.OpenRequest](func() string { return "new" }))
	r := urdr.NewAction(app, "welcome")
	urdr.On(r, accounts, (*testv1.AccountEvent).GetOpened, "welcome", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Opened) error {
		_, rejected, err := deposit.Send(ctx, re, "deposit", depositReq(re.ID, 100))
		if err != nil {
			return err
		}
		if rejected != nil {
			_, _, err = withdraw.Send(ctx, re, "withdraw", withdrawReq(re.ID, 0))
			return err
		}
		return withdraw.Schedule(ctx, re, re.ID, feeDue, withdrawReq(re.ID, 5))
	})
	urdr.On(r, accounts, (*testv1.AccountEvent).GetWithdrawn, "goodbye", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Withdrawn) error {
		if urdr.ActorFrom(ctx) == "admin" {
			// An operator's withdrawal opens an account for the ledger,
			// with an id the command makes.
			res, _, err := open.Send(ctx, re, "open", testv1.OpenRequest_builder{Email: "ledger@example.com"}.Build())
			if err != nil {
				return err
			}
			return withdraw.Schedule(ctx, re, res.ID, feeDue, withdrawReq(res.ID, 1))
		}
		return withdraw.Cancel(ctx, re, re.ID)
	}, urdr.WithTimersOf("welcome"))
	urdr.On(r, accounts, (*testv1.AccountEvent).GetDeposited, "thanks", func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
		if d.GetAmount() == 0 {
			return urdr.Skip(errors.New("nothing deposited"))
		}
		if d.GetAmount() < 0 {
			return errors.New("the ledger is down")
		}
		return nil
	}, urdr.WithOptionalProcessing())
	return welcome{reactor: r, accounts: accounts}
}

func accountEvent(id string, e *testv1.AccountEvent) urdr.Envelope[*testv1.AccountEvent] {
	return urdr.Envelope[*testv1.AccountEvent]{ID: id, Version: 1, Event: e, Position: "example-position"}
}

var opened = testv1.AccountEvent_builder{Opened: testv1.Opened_builder{Email: "a@example.com"}.Build()}.Build()

func TestReactRecordsWhatAReactionSendsAndSchedules(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	r := urdrtest.React(t, w.reactor, w.accounts, accountEvent("1", opened))
	urdrtest.ThenSent(r, depositReq("1", 100))
	urdrtest.ThenSent[*testv1.WithdrawRequest](r)
	cmd, at, ok := urdrtest.Scheduled[*testv1.WithdrawRequest](r, "1")
	if !ok || !at.Equal(feeDue) || !proto.Equal(cmd, withdrawReq("1", 5)) {
		t.Errorf("scheduled %v at %v (%v), want the fee at %v", cmd, at, ok, feeDue)
	}
	if _, _, ok := urdrtest.Scheduled[*testv1.DepositRequest](r, "1"); ok {
		t.Error("a deposit timer is set")
	}
	if r.Err != nil || r.Skipped != "" {
		t.Errorf("failed with %v, skipped %q", r.Err, r.Skipped)
	}
}

func TestReactRejectsWhatTheTestSays(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	r := urdrtest.React(t, w.reactor, w.accounts, accountEvent("1", opened),
		urdrtest.Rejecting[*testv1.DepositRequest](connect.CodeFailedPrecondition))
	urdrtest.ThenSent(r, depositReq("1", 100))
	urdrtest.ThenSent(r, withdrawReq("1", 0))
	if _, _, ok := urdrtest.Scheduled[*testv1.WithdrawRequest](r, "1"); ok {
		t.Error("the fee is scheduled after the bonus was rejected")
	}
}

func TestReactRecordsACanceledTimer(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	withdrawn := testv1.AccountEvent_builder{Withdrawn: testv1.Withdrawn_builder{Amount: 5}.Build()}.Build()
	r := urdrtest.React(t, w.reactor, w.accounts, accountEvent("1", withdrawn))
	if !urdrtest.Canceled[*testv1.WithdrawRequest](r, "1") {
		t.Error("the fee timer is not canceled")
	}
	if urdrtest.Canceled[*testv1.WithdrawRequest](r, "2") || urdrtest.Canceled[*testv1.DepositRequest](r, "1") {
		t.Error("another timer is canceled")
	}
}

func TestReactRunsAsTheEventsActorAndNamesTheStreamsSent(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	e := accountEvent("1", testv1.AccountEvent_builder{Withdrawn: testv1.Withdrawn_builder{Amount: 5}.Build()}.Build())
	e.Metadata.Actor = "admin"
	r := urdrtest.React(t, w.reactor, w.accounts, e)
	urdrtest.ThenSent(r, testv1.OpenRequest_builder{Email: "ledger@example.com"}.Build())
	if _, _, ok := urdrtest.Scheduled[*testv1.WithdrawRequest](r, "new"); !ok {
		t.Error("no timer under the id the command made")
	}
}

func TestReactFailsACommandNamingNoStream(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	reactor := urdr.NewAction(app, "r")
	var rejected *connect.Error
	var err error
	reacting.OnEvery(reactor, accounts, "r", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		_, rejected, err = deposit.Send(ctx, re.A, "deposit", depositReq("", 1))
		return nil
	})
	urdrtest.React(t, reactor, accounts, accountEvent("1", opened))
	if rejected != nil || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("Send returned the rejection %v and the error %v, want an InvalidArgument error", rejected, err)
	}
}

func TestReactFailsWithNoHandlerForTheStream(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	others := urdr.NewStream[Account, *testv1.AccountEvent](app, "other")
	reactor := urdr.NewAction(app, "r")
	reacting.OnEvery(reactor, accounts, "r", func(context.Context, reacting.Event[*testv1.AccountEvent]) error { return nil })
	got := failures(t, func(tb testing.TB) { urdrtest.React(tb, reactor, others, accountEvent("1", opened)) })
	if len(got) != 1 {
		t.Errorf("React on a stream with no handler reported %v, want one failure", got)
	}
}

func TestRejectingPanicsForAnError(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Error("Rejecting(Unavailable) did not panic")
		}
	}()
	urdrtest.Rejecting[*testv1.DepositRequest](connect.CodeUnavailable)
}

func TestReactReportsSkipsAndFailures(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	deposited := func(amount int64) *testv1.AccountEvent {
		return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: amount}.Build()}.Build()
	}
	r := urdrtest.React(t, w.reactor, w.accounts, accountEvent("1", deposited(0)))
	if r.Skipped != "nothing deposited" || r.Err != nil {
		t.Errorf("skipped %q, failed with %v; want skipped", r.Skipped, r.Err)
	}
	r = urdrtest.React(t, w.reactor, w.accounts, accountEvent("1", deposited(-1)))
	if r.Err == nil || r.Skipped != "" {
		t.Errorf("failed with %v, skipped %q; want failed", r.Err, r.Skipped)
	}
	got := failures(t, func(tb testing.TB) {
		urdrtest.ThenSent[*testv1.DepositRequest](urdrtest.React(tb, w.reactor, w.accounts, accountEvent("1", deposited(-1))))
	})
	if len(got) != 1 {
		t.Errorf("ThenSent on a failed reaction reported %v, want one failure", got)
	}
	got = failures(t, func(tb testing.TB) {
		urdrtest.ThenSent(urdrtest.React(tb, w.reactor, w.accounts, accountEvent("1", opened)), depositReq("1", 99))
	})
	if len(got) != 1 {
		t.Errorf("ThenSent with another command reported %v, want one failure", got)
	}
}

// recorder records a test's failures instead of failing.
type recorder struct {
	testing.TB
	failures []string
}

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *recorder) Fatal(args ...any) {
	r.Errorf("%s", fmt.Sprint(args...))
	runtime.Goexit()
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

// failures runs fn with a recorder and returns its failures.
func failures(t *testing.T, fn func(tb testing.TB)) []string {
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(r)
	}()
	<-done
	return r.failures
}

// overdraft warns with the balance a withdrawal left, which the event does not
// say.
func overdraft(app *urdr.App) (*urdr.Action, *urdr.Stream[Account, *testv1.AccountEvent], func() []string) {
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	r := urdr.NewAction(app, "overdraft")
	var mu sync.Mutex
	var seen []string
	urdr.OnWithState(r, accounts, (*testv1.AccountEvent).GetWithdrawn, "overdraft",
		func(_ context.Context, re urdr.ActionContext, a Account, w *testv1.Withdrawn) error {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, fmt.Sprintf("%s@%d: -%d leaves %d", re.ID, re.Version, w.GetAmount(), a.Balance))
			return nil
		})
	return r, accounts, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
}

func depositEvent(amount int64) *testv1.AccountEvent {
	return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: amount}.Build()}.Build()
}

func withdrawn(amount int64) *testv1.AccountEvent {
	return testv1.AccountEvent_builder{Withdrawn: testv1.Withdrawn_builder{Amount: amount}.Build()}.Build()
}

// The state is the one after the event, whatever happened before the Action
// got to it, and the same when the handler is tried again.
func TestOnWithStateGetsTheStateAfterTheEvent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	r := urdr.NewAction(f.app, "balances")
	var mu sync.Mutex
	var seen []string
	urdr.OnWithState(r, f.accounts, (*testv1.AccountEvent).GetDeposited, "balances", func(_ context.Context, re urdr.ActionContext, a Account, _ *testv1.Deposited) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, fmt.Sprintf("%d: %d", re.Version, a.Balance))
		if len(seen) == 1 {
			return errors.New("try again")
		}
		return nil
	})
	f.migrate(t)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	for _, amount := range []int64{100, 50} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	run(t, f.app)
	urdrtest.Settle(t, f.app)
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"2: 100", "2: 100", "3: 150"}; !slices.Equal(seen, want) {
		t.Errorf("saw %q, want %q", seen, want)
	}
}

func TestReactWithHistoryBuildsTheState(t *testing.T) {
	t.Parallel()
	r, accounts, seen := overdraft(urdr.New(urdrtest.NewCluster()))
	e := accountEvent("1", withdrawn(30))
	e.Version = 3
	if got := urdrtest.React(t, r, accounts, e, urdrtest.WithHistory(opened, depositEvent(100))); got.Err != nil {
		t.Fatal(got.Err)
	}
	// Without a history the event is the stream's first.
	if got := urdrtest.React(t, r, accounts, accountEvent("2", withdrawn(30))); got.Err != nil {
		t.Fatal(got.Err)
	}
	want := []string{"1@3: -30 leaves 70", "2@1: -30 leaves -30"}
	if got := seen(); !slices.Equal(got, want) {
		t.Errorf("saw %q, want %q", got, want)
	}
}

func TestReactWithHistoryUpcasts(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	r, accounts, seen := overdraft(app)
	accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if d := e.GetDeposited(); d != nil {
			d.SetAmount(d.GetAmount() * 10)
		}
		return e
	})
	if got := urdrtest.React(t, r, accounts, accountEvent("1", withdrawn(30)), urdrtest.WithHistory(depositEvent(100))); got.Err != nil {
		t.Fatal(got.Err)
	}
	if got, want := seen(), []string{"1@1: -30 leaves 970"}; !slices.Equal(got, want) {
		t.Errorf("saw %q, want %q", got, want)
	}
}

func TestReactRefusesAHistoryOfAnotherStreamType(t *testing.T) {
	t.Parallel()
	r, accounts, _ := overdraft(urdr.New(urdrtest.NewCluster()))
	got := failures(t, func(tb testing.TB) {
		urdrtest.React(tb, r, accounts, accountEvent("1", withdrawn(30)), urdrtest.WithHistory(&testv1.DepositRequest{}))
	})
	if len(got) == 0 {
		t.Error("the history was accepted")
	}
}

// The mistake shows in the reaction, not only once the command is due.
func TestScheduleRefusesACommandWithoutAStream(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount, urdr.WithTargetRules[*testv1.OpenRequest]("test"),
		urdr.WithNewID[*testv1.OpenRequest](urdr.NewID))
	r := urdr.NewAction(app, "timers")
	reacting.OnEvery(r, accounts, "timers", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if err := open.Schedule(ctx, re.A, "open", feeDue, openReq("", "a@example.com")); err != nil {
			t.Errorf("schedule of a command that makes the id: %v", err)
		}
		return deposit.Schedule(ctx, re.A, "deposit", feeDue, depositReq("", 1))
	})
	wantCode(t, urdrtest.React(t, r, accounts, accountEvent("1", opened)).Err, connect.CodeInvalidArgument)
}

// actionOn returns an Action and the accounts that it follows, without a store.
func actionOn(name string) (*urdr.Action, *urdr.Stream[Account, *testv1.AccountEvent]) {
	app := urdr.New(urdrtest.NewCluster())
	return urdr.NewAction(app, name), urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
}

// The steps of two handlers are apart, as they are in a Cell.
func TestReactKeepsTheStepsOfHandlersApart(t *testing.T) {
	t.Parallel()
	action, accounts := actionOn("calls")
	var ran []string
	for _, id := range []string{"charge", "notify"} {
		urdr.On(action, accounts, (*testv1.AccountEvent).GetOpened, id, func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			return urdr.Step(ctx, a, "call", func(context.Context) error { ran = append(ran, id); return nil })
		})
	}
	res := urdrtest.React(t, action, accounts, accountEvent("1", opened))
	if res.Err != nil || !slices.Equal(ran, []string{"charge", "notify"}) || !slices.Equal(res.Steps, []string{"call", "call"}) {
		t.Errorf("ran %q, steps %q: %v", ran, res.Steps, res.Err)
	}
	ran = nil
	res = urdrtest.React(t, action, accounts, accountEvent("1", opened), urdrtest.Recorded("call"))
	if res.Err != nil || len(ran) != 0 || len(res.Steps) != 0 {
		t.Errorf("ran %q, steps %q although recorded: %v", ran, res.Steps, res.Err)
	}
}

// fakeBank is a destination that prepares every request and then answers with
// the response and the error.
type fakeBank struct {
	urdrv1connect.CommandServiceClient
	response *testv1.DepositResponse
	err      error
}

func (c fakeBank) PrepareCommand(context.Context, *v.PrepareCommandRequest) (*v.PrepareCommandResponse, error) {
	return v.PrepareCommandResponse_builder{Contract: v.CommandContract_builder{Source: "bank", Epoch: "1", Operation: "urdrtest.v1.DepositRequest", TargetRules: "test"}.Build()}.Build(), nil
}

func (c fakeBank) ExecuteCommand(context.Context, *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if c.err != nil {
		return nil, c.err
	}
	body, err := proto.Marshal(c.response)
	return v.ExecuteCommandResponse_builder{Response: body}.Build(), err
}

// A handler cannot lose a send without a known decision, as with a Cell.
func TestReactFailsForASendWithoutADecision(t *testing.T) {
	t.Parallel()
	for name, bank := range map[string]fakeBank{
		"an error":          {err: connect.NewError(connect.CodeUnavailable, "away")},
		"no decision in it": {response: &testv1.DepositResponse{}},
	} {
		t.Run(name, func(t *testing.T) {
			app := urdr.New(urdrtest.NewCluster())
			accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
			action, remote := urdr.NewAction(app, "payments"), trackedDeposit(app, bank)
			var got error
			urdr.On(action, accounts, (*testv1.AccountEvent).GetOpened, "pay", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
				_, got = remote.Send(ctx, a, "credit", depositReq("target", 1))
				return nil
			})
			res := urdrtest.React(t, action, accounts, accountEvent("1", opened))
			if got == nil || res.Err == nil {
				t.Errorf("Send returned %v and the handler %v", got, res.Err)
			}
		})
	}
}

// A handler can send its items at the same time.
func TestReactRecordsConcurrentSends(t *testing.T) {
	t.Parallel()
	action, accounts := actionOn("gifts")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	const items = 50
	urdr.On(action, accounts, (*testv1.AccountEvent).GetOpened, "gifts", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
		var all sync.WaitGroup
		errs := make([]error, items)
		for i := range items {
			all.Go(func() { _, _, errs[i] = deposit.SendItem(ctx, a, "gift", fmt.Sprint(i), depositReq(a.ID, 1)) })
		}
		all.Wait()
		return errors.Join(errs...)
	})
	res := urdrtest.React(t, action, accounts, accountEvent("1", opened))
	if n := len(urdrtest.Sent[*testv1.DepositRequest](res)); res.Err != nil || n != items {
		t.Errorf("%d commands: %v", n, res.Err)
	}
}
