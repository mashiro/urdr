package urdr_test

import (
	"context"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

func transfer(s urdr.Both[Account, Account], _ context.Context, cmd *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
	if cmd.GetAmount() > s.A.Balance {
		return nil, nil, connect.Errorf(connect.CodeFailedPrecondition, "insufficient balance")
	}
	return urdr.Events(testv1.AccountEvent_builder{Withdrawn: testv1.Withdrawn_builder{Amount: cmd.GetAmount()}.Build()}.Build()),
		urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build()}.Build()),
		nil
}

func transferReq(from, to string, amount int64) *testv1.TransferRequest {
	return testv1.TransferRequest_builder{FromId: from, ToId: to, Amount: amount}.Build()
}

func newTransfer(f *fixture) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
	return urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId, transfer,
		urdr.WithCommandID((*testv1.TransferRequest).GetCommandId))
}

func TestACommandOnTwoStreamsAppendsToBothOrNeither(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	move := newTransfer(f)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}

	res, err := move.Execute(ctx, transferReq("a", "b", 7))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.A.Balance != 3 || res.State.B.Balance != 7 || res.Versions[0] != 2 || res.Versions[1] != 1 ||
		res.ID != "a" || res.Position == 0 {
		t.Errorf("result = %+v", res)
	}
	// The inline projection saw both sides.
	if f.balance(t, "a") != 3 || f.balance(t, "b") != 7 {
		t.Errorf("balances = %d, %d; want 3, 7", f.balance(t, "a"), f.balance(t, "b"))
	}

	_, err = move.Execute(ctx, transferReq("a", "b", 4))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if got := countEvents(t, f.db); got != 3 {
		t.Errorf("events = %d, want 3: a rejection appends to neither", got)
	}
	_, err = move.Execute(ctx, transferReq("a", "a", 1))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestARepeatedCommandOnTwoStreamsReplaysBothStates(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	move := newTransfer(f)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	req := withID(transferReq("a", "b", 4), "move-1")
	first, err := move.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("b", 100)); err != nil {
		t.Fatal(err)
	}
	again, err := move.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if again.Position != first.Position || again.State.B.Balance != 4 || again.Versions[1] != 1 {
		t.Errorf("replayed %+v, want the first result %+v", again, first)
	}
	// The id names this command on these streams only.
	_, err = move.Execute(ctx, withID(transferReq("b", "a", 4), "move-1"))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestConcurrentCommandsOnTwoStreamsAreDecidedAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	move := newTransfer(f)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 100)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("b", 100)); err != nil {
		t.Fatal(err)
	}
	// Opposite directions at once: neither deadlocks, and the money adds up.
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			from, to := "a", "b"
			if i%2 == 1 {
				from, to = to, from
			}
			if _, err := move.Execute(ctx, transferReq(from, to, 1)); err != nil && connect.CodeOf(err) != connect.CodeAborted {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if sum := f.balance(t, "a") + f.balance(t, "b"); sum != 200 {
		t.Errorf("the balances sum to %d, want 200", sum)
	}
}

func TestACommandOnTwoStreamsSeesTheirIDs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var seen []string
	move := urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId,
		func(s urdr.Both[Account, Account], ctx context.Context, cmd *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
			seen = append(seen, s.AID, s.BID)
			return transfer(s, ctx, cmd)
		},
		urdr.WithNewID[*testv1.TransferRequest](urdr.NewID))
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}

	if _, err := move.Execute(ctx, transferReq("a", "", 7)); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != "a" || seen[1] == "" {
		t.Fatalf("the handler saw ids %q, want a and the id made for the second stream", seen)
	}
	if got := f.balance(t, seen[1]); got != 7 {
		t.Errorf("balance of the new account %s = %d, want 7: the handler saw another id than the command used", seen[1], got)
	}
}

func TestDecide2GivesTheStreamsIDs(t *testing.T) {
	t.Parallel()
	d := urdrtest.Decide2(t, func(s urdr.Both[Account, Account], ctx context.Context, cmd *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
		if s.AID != "a" || s.BID != "b" {
			return nil, nil, connect.Errorf(connect.CodeInvalidArgument, "ids %q and %q", s.AID, s.BID)
		}
		return transfer(s, ctx, cmd)
	}, urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 10}.Build()}.Build()), nil,
		transferReq("a", "b", 3), urdrtest.WithIDs("a", "b"))
	if d.State.AID != "a" || d.State.BID != "b" || d.State.B.Balance != 3 {
		t.Errorf("state = %+v", d.State)
	}
}
