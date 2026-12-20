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

// newTransfer binds Transfer as protoc-gen-urdr writes it from the
// option's second_stream_id: with its command id, and a new id for an
// account the request names none for.
func newTransfer(f *fixture) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
	return testv1.NewAccountServiceTransferCommand(f.accounts, f.accounts, transfer)
}

func TestACommandOnTwoStreamsAppendsToBothOrNeither(t *testing.T) {
	accountApps(t, testACommandOnTwoStreamsAppendsToBothOrNeither)
}

func testACommandOnTwoStreamsAppendsToBothOrNeither(t *testing.T, newFixture fixtureFactory) {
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
		res.ID != "a" || res.Token == "" {
		t.Errorf("result = %+v", res)
	}
	// The transaction callback saw both sides.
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
	accountApps(t, testARepeatedCommandOnTwoStreamsReplaysBothStates)
}

func testARepeatedCommandOnTwoStreamsReplaysBothStates(t *testing.T, newFixture fixtureFactory) {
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
	if again.Token != first.Token || again.State.B.Balance != 4 || again.Versions[1] != 1 {
		t.Errorf("replayed %+v, want the first result %+v", again, first)
	}
	// Reversing the pair changes the stream that owns the command ID.
	_, err = move.Execute(ctx, withID(transferReq("b", "a", 4), "move-1"))
	if f.cell == nil {
		wantCode(t, err, connect.CodeInvalidArgument)
	} else if err != nil {
		t.Fatal(err)
	}
	_, err = move.Execute(ctx, withID(transferReq("a", "c", 4), "move-1"))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestConcurrentCommandsOnTwoStreamsAreDecidedAgain(t *testing.T) {
	accountApps(t, testConcurrentCommandsOnTwoStreamsAreDecidedAgain)
}

func testConcurrentCommandsOnTwoStreamsAreDecidedAgain(t *testing.T, newFixture fixtureFactory) {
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
	accountApps(t, testACommandOnTwoStreamsSeesTheirIDs)
}

func testACommandOnTwoStreamsSeesTheirIDs(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	var seen []string
	move := testv1.NewAccountServiceTransferCommand(f.accounts, f.accounts,
		func(s urdr.Both[Account, Account], ctx context.Context, cmd *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
			seen = append(seen, s.AID, s.BID)
			return transfer(s, ctx, cmd)
		})
	f.migrate(t)
	for _, id := range []string{"a", "c"} {
		if _, err := f.deposit.Execute(ctx, depositReq(id, 10)); err != nil {
			t.Fatal(err)
		}
	}

	req := withID(transferReq("a", "", 7), "move-1")
	res, err := move.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != "a" || seen[1] == "" {
		t.Fatalf("the handler saw ids %q, want a and the id made for the second stream", seen)
	}
	if got := f.balance(t, seen[1]); got != 7 {
		t.Errorf("balance of the new account %s = %d, want 7: the handler saw another id than the command used", seen[1], got)
	}
	if len(res.IDs) != 2 || res.IDs[0] != "a" || res.IDs[1] != seen[1] {
		t.Errorf("result ids = %q, want a and %s", res.IDs, seen[1])
	}

	// Sent again, it names the stream it made the first time.
	again, err := move.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if again.State.AID != "a" || again.State.BID != seen[1] || len(again.IDs) != 2 || again.IDs[1] != seen[1] || again.Token != res.Token {
		t.Errorf("replayed %+v, want the first result on a and %s", again, seen[1])
	}
	// The generated RPC answers with both ids, in the fields named as the
	// request's.
	resp, err := testv1.RespondAccountServiceTransfer(move)(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetFromId() != "a" || resp.GetToId() != seen[1] || resp.GetToken() != res.Token {
		t.Errorf("response %v, want from a to %s at %s", resp, seen[1], res.Token)
	}
	// The second ID is stable per first stream and command ID.
	other, err := move.Execute(ctx, withID(transferReq("c", "", 7), "move-1"))
	if f.cell == nil {
		wantCode(t, err, connect.CodeInvalidArgument)
		if got := f.balance(t, "c"); got != 10 {
			t.Errorf("balance of c = %d, want 10", got)
		}
	} else if err != nil || other.IDs[1] == res.IDs[1] || f.balance(t, "c") != 3 {
		t.Fatalf("command on a new first stream reused its destination: %v, %v", other.IDs, err)
	}
	// With the first stream's id made up, the second must be the same.
	res, err = move.Execute(ctx, withID(transferReq("", "c", 0), "move-2"))
	if err != nil {
		t.Fatal(err)
	}
	if again, err := move.Execute(ctx, withID(transferReq("", "c", 0), "move-2")); err != nil || again.IDs[0] != res.IDs[0] {
		t.Errorf("sent again: %v, %v; want the first stream %s", again.IDs, err, res.IDs[0])
	}
	_, err = move.Execute(ctx, withID(transferReq("", "a", 0), "move-2"))
	wantCode(t, err, connect.CodeInvalidArgument)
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

func TestDecide2UpcastsGivenAndDecidedEventsOnBothStreams(t *testing.T) {
	t.Parallel()
	given := func(amount int64) []*testv1.AccountEvent {
		return urdr.Events(testv1.Deposited_builder{Amount: amount}.AccountEvent())
	}
	d := urdrtest.Decide2(t, transfer, given(10), given(2), transferReq("a", "b", 3), urdrtest.Upcast(depositsInCents))
	if d.State.A.Balance != 7 || d.State.A.MoneyIns != 1 || d.State.B.Balance != 5 || d.State.B.MoneyIns != 2 {
		t.Errorf("state = %+v, want balances 7 and 5 with 1 and 2 upcast deposits", d.State)
	}
}
