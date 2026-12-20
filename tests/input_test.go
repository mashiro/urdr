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

// A deposit whose handler takes a limit loaded from outside: the input of
// the commands these tests bind.
type limit struct{ Max int64 }

func depositUpTo(a Account, _ context.Context, cmd *testv1.LimitedDepositRequest, in limit) ([]*testv1.AccountEvent, error) {
	if a.Balance+cmd.GetAmount() > in.Max {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "over the limit")
	}
	return urdr.Events(testv1.Deposited_builder{Amount: cmd.GetAmount()}.AccountEvent()), nil
}

func limitedReq(id string, amount int64) *testv1.LimitedDepositRequest {
	return testv1.LimitedDepositRequest_builder{AccountId: id, Amount: amount}.Build()
}

func TestTheHandlerGetsWhatLoadLoaded(t *testing.T) { accountApps(t, testTheHandlerGetsWhatLoadLoaded) }

func testTheHandlerGetsWhatLoadLoaded(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	var loads atomic.Int32
	deposit := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(ctx context.Context, cmd *testv1.LimitedDepositRequest) (limit, error) {
			loads.Add(1)
			return limit{Max: 10}, nil
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))

	res, err := deposit.Execute(ctx, limitedReq("1", 7))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 7 || res.Version != 1 {
		t.Errorf("result = %+v, want balance and version 7, 1", res)
	}
	_, err = deposit.Execute(ctx, limitedReq("1", 4))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if got := loads.Load(); got != 2 {
		t.Errorf("loads = %d, want one per run", got)
	}
}

// Load runs once per run of the command, however many times the handler
// is decided.
func TestLoadRunsOnceWhileTheHandlerIsDecidedAgain(t *testing.T) {
	accountApps(t, testLoadRunsOnceWhileTheHandlerIsDecidedAgain)
}

func testLoadRunsOnceWhileTheHandlerIsDecidedAgain(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t, urdr.WithMaxAttempts(3))
	f.migrate(t)

	var loads, decisions atomic.Int32
	overtaken := false
	contended := urdr.NewCommandWith(f.accounts, (*testv1.ContendedDepositRequest).GetAccountId,
		func(ctx context.Context, cmd *testv1.ContendedDepositRequest) (limit, error) {
			loads.Add(1)
			return limit{Max: 100}, nil
		},
		func(a Account, ctx context.Context, cmd *testv1.ContendedDepositRequest, in limit) ([]*testv1.AccountEvent, error) {
			decisions.Add(1)
			// The first decision is overtaken by another command on the stream.
			if !overtaken {
				overtaken = true
				if _, err := f.deposit.Execute(ctx, depositReq(cmd.GetAccountId(), 1)); err != nil {
					return nil, err
				}
			}
			return depositUpTo(a, ctx, limitedReq(cmd.GetAccountId(), cmd.GetAmount()), in)
		})

	res, err := contended.Execute(ctx, testv1.ContendedDepositRequest_builder{AccountId: "1", Amount: 2}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 3 || res.Version != 2 {
		t.Errorf("result = %+v, want balance 3 at version 2", res)
	}
	if loads.Load() != 1 || decisions.Load() != 2 {
		t.Errorf("loads, decisions = %d, %d; want 1, 2", loads.Load(), decisions.Load())
	}
}

// A load that fails is an outage, not a decision: the client may send the
// command again with the same id, and it runs then.
func TestALoadFailureIsUnavailableAndNotRecorded(t *testing.T) {
	accountApps(t, testALoadFailureIsUnavailableAndNotRecorded)
}

func testALoadFailureIsUnavailableAndNotRecorded(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	fail := true
	deposit := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(ctx context.Context, cmd *testv1.LimitedDepositRequest) (limit, error) {
			if fail {
				return limit{}, errors.New("the limit service is down")
			}
			return limit{Max: 10}, nil
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))

	_, err := deposit.Execute(ctx, withID(limitedReq("1", 7), "k1"))
	wantCode(t, err, connect.CodeUnavailable)
	var ce *connect.Error
	if errors.As(err, &ce) && ce.Message() == "the limit service is down" {
		t.Error("the load's error reached the client; want it kept as the cause")
	}
	fail = false
	res, err := deposit.Execute(ctx, withID(limitedReq("1", 7), "k1"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 1 {
		t.Errorf("version = %d, want 1: the command ran once the load worked", res.Version)
	}
}

// A load returning a *connect.Error decides: it keeps its code and is
// recorded under the command id.
func TestALoadConnectErrorIsADecision(t *testing.T) { accountApps(t, testALoadConnectErrorIsADecision) }

func testALoadConnectErrorIsADecision(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	var loads atomic.Int32
	deposit := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(ctx context.Context, cmd *testv1.LimitedDepositRequest) (limit, error) {
			loads.Add(1)
			return limit{}, connect.NewError(connect.CodeNotFound, "no such customer")
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))

	for range 2 {
		_, err := deposit.Execute(ctx, withID(limitedReq("1", 7), "k1"))
		wantCode(t, err, connect.CodeNotFound)
	}
	if got := loads.Load(); got != 2 {
		t.Errorf("loads = %d, want 2: the load runs again for a command sent again", got)
	}
}

func TestACommandOnTwoStreamsTakesAnInputToo(t *testing.T) {
	accountApps(t, testACommandOnTwoStreamsTakesAnInputToo)
}

func testACommandOnTwoStreamsTakesAnInputToo(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	// A transfer with a fee loaded from outside.
	move := urdr.NewCommand2With(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId,
		func(ctx context.Context, cmd *testv1.TransferRequest) (int64, error) { return 1, nil },
		func(s urdr.Both[Account, Account], ctx context.Context, cmd *testv1.TransferRequest, fee int64) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
			if cmd.GetAmount()+fee > s.A.Balance {
				return nil, nil, connect.Errorf(connect.CodeFailedPrecondition, "insufficient balance")
			}
			return urdr.Events(testv1.Withdrawn_builder{Amount: cmd.GetAmount() + fee}.AccountEvent()),
				urdr.Events(testv1.Deposited_builder{Amount: cmd.GetAmount()}.AccountEvent()), nil
		})
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	res, err := move.Execute(ctx, transferReq("a", "b", 7))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.A.Balance != 2 || res.State.B.Balance != 7 {
		t.Errorf("balances = %d, %d; want 2, 7", res.State.A.Balance, res.State.B.Balance)
	}
	_, err = move.Execute(ctx, transferReq("a", "b", 2))
	wantCode(t, err, connect.CodeFailedPrecondition)
}

// urdrtest.DecideWith tests a handler with an input on the input as given.
func TestDecideWithTakesTheInput(t *testing.T) {
	t.Parallel()
	given := urdr.Events(testv1.Deposited_builder{Amount: 8}.AccountEvent())
	urdrtest.DecideWith(t, depositUpTo, given, limitedReq("1", 2), limit{Max: 10}).
		Then(testv1.Deposited_builder{Amount: 2}.AccountEvent())
	urdrtest.DecideWith(t, depositUpTo, given, limitedReq("1", 3), limit{Max: 10}).
		ThenRejected(connect.CodeFailedPrecondition)
}
