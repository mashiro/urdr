package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

func expecting(req *testv1.WithdrawRequest, version uint64) *testv1.WithdrawRequest {
	req.SetExpectedVersion(version)
	return req
}

// A command expecting the stream at the version it read runs; one
// expecting an older version, someone else having changed the stream
// since, is Aborted without running.
func TestACommandRunsOnlyAtTheVersionItExpects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	for range 2 {
		if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
			t.Fatal(err)
		}
	}
	res, err := f.withdraw.Execute(ctx, expecting(withdrawReq("1", 3), 2))
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 3 {
		t.Errorf("version = %d, want 3", res.Version)
	}

	_, err = f.withdraw.Execute(ctx, expecting(withdrawReq("1", 3), 2))
	wantCode(t, err, connect.CodeAborted)
	if got := countEvents(t, f.cell); got != 3 {
		t.Errorf("events = %d, want 3: an Aborted command appends nothing", got)
	}
	_, err = f.withdraw.Execute(ctx, expecting(withdrawReq("1", 3), 4))
	wantCode(t, err, connect.CodeAborted)

	// 0 expects no version.
	if _, err := f.withdraw.Execute(ctx, withdrawReq("1", 3)); err != nil {
		t.Fatal(err)
	}
	if got := f.balance(t, "1"); got != 14 {
		t.Errorf("balance = %d, want 14", got)
	}
	// A stream without events is at version 0.
	_, err = f.withdraw.Execute(ctx, expecting(withdrawReq("new", 1), 1))
	wantCode(t, err, connect.CodeAborted)
}

// An Aborted command is not recorded under its command id: sent again
// with the version the client then reads, it runs, and sent once more it
// gets that outcome.
func TestAnAbortedCommandCanBeSentAgainWithItsID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	_, err := f.withdraw.Execute(ctx, withID(expecting(withdrawReq("1", 4), 7), "w"))
	wantCode(t, err, connect.CodeAborted)
	first, err := f.withdraw.Execute(ctx, withID(expecting(withdrawReq("1", 4), 1), "w"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.withdraw.Execute(ctx, withID(expecting(withdrawReq("1", 4), 1), "w"))
	if err != nil {
		t.Fatalf("sent again after it ran: %v, want its outcome", err)
	}
	if again.Version != first.Version || f.balance(t, "1") != 6 {
		t.Errorf("sent again: version %d (first %d), balance %d; want the first outcome and 6", again.Version, first.Version, f.balance(t, "1"))
	}
}

// An Action cannot read the stream again and choose another version, so its
// command is rejected at a stale one. The rejection is recorded: a retry of the
// event gets the same answer, although the stream has moved on.
func TestASentCommandIsRejectedAtAStaleVersion(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	deposit := func(id string) error {
		_, err := f.deposit.Execute(ctx, depositReq(id, 10))
		return err
	}
	var answers []string // The worker calls the handler once at a time.
	mail := urdr.NewAction(f.app, "mail")
	urdr.On(mail, f.accounts, (*testv1.AccountEvent).GetDeposited, "mail", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		if a.ID != "source" {
			return nil
		}
		_, rejected, err := f.withdraw.Send(ctx, a, "fee", expecting(withdrawReq("target", 4), 1))
		if err != nil {
			return err
		}
		if rejected.Code() != connect.CodeFailedPrecondition {
			t.Errorf("rejected = %v, want FailedPrecondition", rejected)
		}
		if answers = append(answers, rejected.Error()); len(answers) > 1 {
			return nil
		}
		return errors.Join(errors.New("again"), deposit("target"))
	})
	f.migrate(t)
	for _, id := range []string{"target", "target", "source"} {
		if err := deposit(id); err != nil {
			t.Fatal(err)
		}
	}
	urdrtest.Run(t, f.app)
	urdrtest.Settle(t, f.app)
	if len(answers) != 2 || answers[0] != answers[1] {
		t.Errorf("answers = %q, want the same one twice", answers)
	}
	if got := f.balance(t, "target"); got != 30 {
		t.Errorf("balance = %d, want 30", got)
	}
}

// For a command on two streams, the expected version is the first
// stream's.
func TestACommandOnTwoStreamsExpectsTheFirstStreamsVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	want := uint64(1)
	move := urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId, transfer,
		urdr.WithExpectedVersion(func(*testv1.TransferRequest) uint64 { return want }))
	f.migrate(t)
	for _, id := range []string{"a", "b", "b"} {
		if _, err := f.deposit.Execute(ctx, depositReq(id, 10)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := move.Execute(ctx, transferReq("a", "b", 1)); err != nil {
		t.Fatal(err)
	}
	_, err := move.Execute(ctx, transferReq("a", "b", 1))
	wantCode(t, err, connect.CodeAborted)
	want = 2
	if _, err := move.Execute(ctx, transferReq("a", "b", 1)); err != nil {
		t.Fatal(err)
	}
}

func TestWithExpectedVersionNeedsAField(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Error("WithExpectedVersion(nil) did not panic")
		}
	}()
	urdr.WithExpectedVersion[*testv1.WithdrawRequest](nil)
}

// A request sent again with the same command id while the first one runs
// gets the first one's outcome, not Aborted for the version the first one
// moved the stream to.
func TestARequestSentAgainWhileTheFirstRunsGetsItsOutcome(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// The fixture without its withdrawal, which this test binds with a Load.
	db, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	f := &fixture{cell: another(), another: another, db: db, app: app, accounts: accounts,
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)}
	waiting, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	withdraw := urdr.NewCommandWith(f.accounts, (*testv1.WithdrawRequest).GetAccountId,
		func(context.Context, *testv1.WithdrawRequest) (struct{}, error) {
			if calls.Add(1) == 1 {
				// The request sent first waits here until the one sent
				// again has run.
				close(waiting)
				<-release
			}
			return struct{}{}, nil
		},
		func(a Account, ctx context.Context, cmd *testv1.WithdrawRequest, _ struct{}) ([]*testv1.AccountEvent, error) {
			return a.Withdraw(ctx, cmd)
		},
		urdr.WithCommandID((*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId), urdr.WithTargetRules[*testv1.WithdrawRequest]("test"),
		urdr.WithExpectedVersion((*testv1.WithdrawRequest).GetExpectedVersion))
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	req := func() *testv1.WithdrawRequest { return withID(expecting(withdrawReq("1", 4), 1), "w") }
	type outcome struct {
		res urdr.Result[Account]
		err error
	}
	slow := make(chan outcome, 1)
	go func() {
		res, err := withdraw.Execute(ctx, req())
		slow <- outcome{res, err}
	}()
	<-waiting
	fast, err := withdraw.Execute(ctx, req())
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	got := <-slow
	if got.err != nil {
		t.Fatalf("the request sent first, after the other ran: %v, want its outcome", got.err)
	}
	if got.res.Version != fast.Version || f.balance(t, "1") != 6 {
		t.Errorf("version %d (the other's %d), balance %d; want the other's outcome and 6", got.res.Version, fast.Version, f.balance(t, "1"))
	}
}
