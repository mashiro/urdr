package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// A repeated command gets its first result whatever its handler does when
// it is run again.
func TestARepeatedCommandWhoseHandlerFailsGetsItsFirstResult(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var decisions atomic.Int32
	deposit := urdr.NewCommand(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
			if decisions.Add(1) > 1 {
				return nil, errors.New("the handler broke")
			}
			return a.Deposit(ctx, depositReq(cmd.GetAccountId(), cmd.GetAmount()))
		}, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	f.migrate(t)
	req := func() *testv1.LimitedDepositRequest {
		return withID(limitedReq("1", 5), "c1")
	}
	first, err := deposit.Execute(ctx, req())
	if err != nil {
		t.Fatal(err)
	}
	again, err := deposit.Execute(ctx, req())
	if err != nil || again.Token != first.Token || again.Version != first.Version {
		t.Errorf("the command sent again = %+v, %v; want the first result replayed", again, err)
	}
	if b := f.balance(t, "1"); b != 5 {
		t.Errorf("balance = %d, want 5", b)
	}
}

// A command sent again on a stream without inline callbacks commits
// nothing with its refused claim, in the one round trip of its batch,
// instead of failing and rolling back. The batch returns the outcome
// recorded under the id, and the state at its version is of the events
// the process keeps: one round trip, also after later events.
func TestACommandSentAgainCommitsNothingWithItsRefusedClaim(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	deposit, _ := savers(tr.fixture)
	tr.migrate(t)
	ctx := t.Context()
	req := func(amount int64, id string) *testv1.LimitedDepositRequest {
		return testv1.LimitedDepositRequest_builder{AccountId: "1", Amount: amount, CommandId: id}.Build()
	}
	var first urdr.Result[Account]
	for _, id := range []string{"w1", "w2", "d1"} {
		res, err := deposit.Execute(ctx, req(1, id))
		if err != nil {
			t.Fatal(err)
		}
		first = res
	}
	for range 2 {
		again, err := deposit.Execute(ctx, req(1, "d1"))
		if err != nil || again.Token != first.Token || again.Version != 3 || again.State.Balance != 3 {
			t.Fatalf("the command sent again = %+v, %v; want the first result %+v", again, err, first)
		}

	}
	// A command without events sent again leaves the first outcome too.
	for range 2 {
		res, err := deposit.Execute(ctx, req(1, "d1"))
		if err != nil || res.Token != first.Token {
			t.Errorf("the command sent once more = %+v, %v; want the first result", res, err)
		}
	}
	if res, err := deposit.Execute(ctx, req(1, "")); err != nil || res.Version != 4 {
		t.Errorf("the next deposit = %+v, %v; want version 4: the commands sent again appended nothing", res, err)
	}
	// After a later event the command sent again still gets the state at
	// its version, from the events kept.

	again, err := deposit.Execute(ctx, req(1, "d1"))
	if err != nil || again.Version != 3 || again.State.Balance != 3 {
		t.Errorf("the command sent again after a later event = %+v, %v; want version 3 and a balance of 3", again, err)
	}
}

func savers(f *fixture) (
	deposit *urdr.Command[Account, *testv1.LimitedDepositRequest],
	move *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest],
) {
	savings := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "savings")
	deposit = urdr.NewCommand(savings, (*testv1.LimitedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
			return oneDeposit(a, ctx, cmd.GetAmount())
		},
		urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	move = urdr.NewCommand2(savings, (*testv1.TransferRequest).GetFromId, savings, (*testv1.TransferRequest).GetToId, transfer,
		urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId), urdr.WithTargetRules[*testv1.TransferRequest]("test"))
	return deposit, move
}
