package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"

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
// rejected; a deposit of nothing is given up on.
type welcome struct {
	reactor  *urdr.Action
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
}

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
		return nil
	})
	urdr.On(r, accounts, (*testv1.AccountEvent).GetWithdrawn, "goodbye", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Withdrawn) error {
		if urdr.ActorFrom(ctx) == "admin" {
			// An operator's withdrawal opens an account for the ledger,
			// with an id the command makes.
			res, _, err := open.Send(ctx, re, "open", testv1.OpenRequest_builder{Email: "ledger@example.com"}.Build())
			if err != nil {
				return err
			}
			_, _, err = withdraw.Send(ctx, re, "withdraw", withdrawReq(res.ID, 1))
			return err
		}
		return nil
	})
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

func TestReactRecordsWhatAReactionSends(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	r := urdrtest.React(t, w.reactor, w.accounts, accountEvent("1", opened))
	urdrtest.ThenSent(r, depositReq("1", 100))
	urdrtest.ThenSent[*testv1.WithdrawRequest](r)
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
}

func TestReactRunsAsTheEventsActorAndNamesTheStreamsSent(t *testing.T) {
	t.Parallel()
	w := newWelcome()
	e := accountEvent("1", testv1.AccountEvent_builder{Withdrawn: testv1.Withdrawn_builder{Amount: 5}.Build()}.Build())
	e.Metadata.Actor = "admin"
	r := urdrtest.React(t, w.reactor, w.accounts, e)
	urdrtest.ThenSent(r, testv1.OpenRequest_builder{Email: "ledger@example.com"}.Build())
	// The second command names the stream with the id that the first one made.
	urdrtest.ThenSent(r, withdrawReq("new", 1))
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
