package urdr_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// requiring binds Deposit and Withdraw with options, counting the runs of
// their handlers.
func requiring(f *fixture, deposit urdr.CommandOption[*testv1.DepositRequest], withdraw urdr.CommandOption[*testv1.WithdrawRequest]) (*urdr.Command[Account, *testv1.DepositRequest], *urdr.Command[Account, *testv1.WithdrawRequest], *int) {
	app := urdr.New(f.another())
	accounts := testv1.NewAccountStream[Account](app)
	ran := new(int)
	return testv1.NewAccountServiceDepositCommand(accounts, func(a Account, ctx context.Context, c *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			*ran++
			return a.Deposit(ctx, c)
		}, deposit),
		testv1.NewAccountServiceWithdrawCommand(accounts, func(a Account, ctx context.Context, c *testv1.WithdrawRequest) ([]*testv1.AccountEvent, error) {
			*ran++
			return a.Withdraw(ctx, c)
		}, withdraw), ran
}

func TestACommandRequiresItsStreamToExistOrNot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	create, change, ran := requiring(f, urdr.WithNewStream, urdr.WithExistingStream)

	missing := withID(withdrawReq("1", 1), "early")
	_, err := change.Execute(ctx, missing)
	wantCode(t, err, connect.CodeNotFound)
	if *ran != 0 {
		t.Error("the handler ran for a missing stream")
	}
	first := withID(depositReq("1", 10), "create")
	res, err := create.Execute(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := change.Execute(ctx, withdrawReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	*ran = 0
	_, err = create.Execute(ctx, depositReq("1", 10))
	wantCode(t, err, connect.CodeAlreadyExists)
	// A repeated create gets its first outcome.
	again, err := create.Execute(ctx, first)
	if err != nil || again.Version != res.Version {
		t.Errorf("the create sent again: %+v, %v; want version %d", again, err, res.Version)
	}
	// So does the rejected change, though the stream exists by now.
	_, err = change.Execute(ctx, missing)
	wantCode(t, err, connect.CodeNotFound)
	if *ran != 0 {
		t.Error("a handler ran for a refused or repeated command")
	}
	if got := countEvents(t, f.cell); got != 2 {
		t.Errorf("events = %d, want 2", got)
	}
}

// A process that remembers a stream as empty finds it exists before it
// refuses a command, also when it decides without looking first.
func TestAStreamMadeElsewhereExists(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	_, change, _ := requiring(f, urdr.WithNewStream, urdr.WithExistingStream)
	_, err := change.Execute(ctx, withdrawReq("1", 1))
	wantCode(t, err, connect.CodeNotFound)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := change.ExecuteSpeculative(ctx, withID(withdrawReq("1", 1), "w")); err != nil {
		t.Errorf("deciding on a stale prefix: %v", err)
	}
}

func TestOneOfConcurrentCreatesIsAccepted(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	create, _, _ := requiring(f, urdr.WithNewStream, urdr.WithExistingStream)
	errs := make(chan error, 4)
	for range cap(errs) {
		go func() {
			_, err := create.Execute(context.Background(), depositReq("1", 10))
			errs <- err
		}()
	}
	accepted := 0
	for range cap(errs) {
		if err := <-errs; err == nil {
			accepted++
		} else if connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Errorf("a create failed: %v, want already_exists", err)
		}
	}
	if accepted != 1 || countEvents(t, f.cell) != 1 {
		t.Errorf("accepted %d creates, want 1", accepted)
	}
}

func TestEachOfTwoStreamsHasItsRequirement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	move := testv1.NewAccountServiceTransferCommand(f.accounts, f.accounts, transfer, urdr.WithExistingStream, urdr.WithNewSecondStream)
	f.migrate(t)
	_, err := move.Execute(ctx, transferReq("a", "b", 0))
	wantCode(t, err, connect.CodeNotFound)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := move.Execute(ctx, transferReq("a", "b", 3)); err != nil {
		t.Fatal(err)
	}
	_, err = move.Execute(ctx, transferReq("a", "b", 3))
	wantCode(t, err, connect.CodeAlreadyExists)
	if got := countEvents(t, f.cell); got != 3 {
		t.Errorf("events = %d, want 3", got)
	}
}

func TestARequirementOfASecondStreamNeedsOne(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for _, opt := range []urdr.CommandOption[*testv1.LimitedDepositRequest]{
		urdr.WithExistingSecondStream[*testv1.LimitedDepositRequest], urdr.WithNewSecondStream[*testv1.LimitedDepositRequest],
		urdr.WithNewSecondID[*testv1.LimitedDepositRequest](urdr.NewID),
	} {
		v := panics(func() {
			urdr.NewCommand(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
				func(Account, context.Context, *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
					return nil, nil
				}, opt)
		})
		if v == nil || !strings.Contains(fmt.Sprint(v), "decides on one stream") {
			t.Errorf("panic = %v, want one about the second stream", v)
		}
	}
}
