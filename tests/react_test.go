package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// welcome is a process manager tested without a database: on an opened
// account it deposits a bonus, or closes the account when the bonus is
// rejected, and sets a timer to withdraw a fee; a withdrawal cancels the
// timer; a deposit of nothing is given up on.
type welcome struct {
	reactor  *urdr.Reactor
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
}

var feeDue = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newWelcome() welcome {
	app := urdr.New(urdrtest.NewCluster(accountTypes...)) // nothing runs against the store
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	withdraw := urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw)
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithNewID[*testv1.OpenRequest](func() string { return "new" }))
	r := urdr.NewReactor(app, "welcome")
	urdr.ReactTo(r, accounts, (*testv1.AccountEvent).GetOpened, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
		_, rejected, err := deposit.Send(ctx, re, depositReq(re.ID, 100))
		if err != nil {
			return err
		}
		if rejected != nil {
			_, _, err = withdraw.Send(ctx, re, withdrawReq(re.ID, 0))
			return err
		}
		return withdraw.Schedule(ctx, re, re.ID, feeDue, withdrawReq(re.ID, 5))
	})
	urdr.ReactTo(r, accounts, (*testv1.AccountEvent).GetWithdrawn, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], _ *testv1.Withdrawn) error {
		if urdr.ActorFrom(ctx) == "admin" {
			// An operator's withdrawal opens an account for the ledger,
			// with an id the command makes.
			res, _, err := open.Send(ctx, re, testv1.OpenRequest_builder{Email: "ledger@example.com"}.Build())
			if err != nil {
				return err
			}
			return withdraw.Schedule(ctx, re, res.ID, feeDue, withdrawReq(res.ID, 1))
		}
		return withdraw.Cancel(ctx, re, re.ID)
	})
	urdr.ReactTo(r, accounts, (*testv1.AccountEvent).GetDeposited, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
		if d.GetAmount() == 0 {
			return urdr.Skip(errors.New("nothing deposited"))
		}
		if d.GetAmount() < 0 {
			return errors.New("the ledger is down")
		}
		return nil
	})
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

func TestReactRejectsACommandNamingNoStream(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster(accountTypes...))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	reactor := urdr.NewReactor(app, "r")
	var rejected *connect.Error
	urdr.React(reactor, accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		var err error
		_, rejected, err = deposit.Send(ctx, re, depositReq("", 1))
		return err
	})
	urdrtest.React(t, reactor, accounts, accountEvent("1", opened))
	if connect.CodeOf(rejected) != connect.CodeInvalidArgument {
		t.Errorf("Send rejected it with %v, want InvalidArgument", rejected)
	}
}

func TestReactFailsWithNoHandlerForTheStream(t *testing.T) {
	t.Parallel()
	app := urdr.New(urdrtest.NewCluster(accountTypes...))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	others := urdr.NewStream[Account, *testv1.AccountEvent](app, "other")
	reactor := urdr.NewReactor(app, "r")
	urdr.React(reactor, accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error { return nil })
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
