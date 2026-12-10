package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// statementsUnder returns the names of the statements and batches sent
// under the span.
func statementsUnder(tr *traced, parent sdktrace.ReadOnlySpan) (out []string) {
	for _, s := range tr.spans.Ended() {
		if s.InstrumentationScope().Name == "github.com/exaring/otelpgx" && s.Parent().SpanID() == parent.SpanContext().SpanID() &&
			s.Name() != "pool.acquire" {
			out = append(out, s.Name())
		}
	}
	return out
}

// A command whose streams the process does not keep read each of them
// before deciding. Once the command found eight such streams in a row
// without events, it decides on a stream it does not keep as on a new one,
// without reading it: the append's version check tells when it was not.
func TestACommandThatKeepsCreatingStreamsStopsReadingThemFirst(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	tr.migrate(t)
	ctx := t.Context()
	const name = "urdr.command urdrtest.v1.DepositRequest"
	deposit := func(id string, amount int64, commandID string) (urdr.Result[Account], []string) {
		t.Helper()
		before := len(tr.named(name))
		res, err := tr.deposit.Execute(ctx, withID(depositReq(id, amount), commandID))
		if err != nil {
			t.Fatalf("the deposit to %s: %v", id, err)
		}
		return res, statementsUnder(tr, tr.named(name)[before])
	}
	for i := range 8 {
		if _, ran := deposit(fmt.Sprintf("new-%d", i), 1, ""); !slices.Contains(ran, "SELECT") {
			t.Fatalf("deposit %d to a stream not kept ran %q, want it to read the stream", i, ran)
		}
	}
	res, ran := deposit("ninth", 3, "")
	if slices.Contains(ran, "SELECT") || res.Version != 1 || res.State.Balance != 3 {
		t.Errorf("the ninth deposit to a new stream = %+v, ran %q; want version 1 without a read of the stream", res, ran)
	}
	if res, ran := deposit("ninth", 1, ""); slices.Contains(ran, "SELECT") || res.Version != 2 || res.State.Balance != 4 {
		t.Errorf("the next deposit to it = %+v, ran %q; want version 2 on the kept state", res, ran)
	}

	// A stream another process wrote is not new: the command is decided on
	// its events, once, and the command goes back to reading first.
	other := newFixtureFor(tr.db, tr.another)
	if _, err := other.deposit.Execute(ctx, depositReq("theirs", 5)); err != nil {
		t.Fatal(err)
	}
	res, _ = deposit("theirs", 2, "k1")
	if res.Version != 2 || res.State.Balance != 7 {
		t.Errorf("the deposit to another process's stream = %+v, want version 2 and a balance of 7", res)
	}
	if b := tr.balance(t, "theirs"); b != 7 {
		t.Errorf("the projection's balance = %d, want 7: the inline callback ran once", b)
	}
	again, err := tr.deposit.Execute(ctx, withID(depositReq("theirs", 2), "k1"))
	if err != nil || again.Token != res.Token || again.Version != res.Version {
		t.Errorf("the command sent again = %+v, %v; want the first result %+v", again, err, res)
	}
	if res, ran := deposit("theirs", 1, ""); slices.Contains(ran, "SELECT") || res.State.Balance != 8 {
		t.Errorf("the next deposit to it = %+v, ran %q; want it decided on the kept state", res, ran)
	}
	if _, ran := deposit("tenth", 1, ""); !slices.Contains(ran, "SELECT") {
		t.Errorf("the deposit to a stream not kept after a wrong guess ran %q, want it to read the stream", ran)
	}
}

// A decision the state of a new stream refuses is made on the stream's
// events when the stream was only taken for a new one.
func TestARefusalOnAStreamTakenForNewIsDecidedOnItsEvents(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	toOpen := urdr.NewCommand(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(a Account, _ context.Context, cmd *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
			if !a.Open {
				return nil, connect.NewError(connect.CodeFailedPrecondition, "the account is not open")
			}
			return urdr.Events(testv1.AccountEvent_builder{
				Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build(),
			}.Build()), nil
		})
	f.migrate(t)
	ctx := t.Context()
	for i := range 9 {
		_, err := toOpen.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: fmt.Sprintf("none-%d", i), Amount: 1}.Build())
		wantCode(t, err, connect.CodeFailedPrecondition)
	}
	other := newFixtureFor(f.db, f.another)
	if _, err := other.open.Execute(ctx, testv1.OpenRequest_builder{AccountId: "theirs", Email: "a@example.com"}.Build()); err != nil {
		t.Fatal(err)
	}
	res, err := toOpen.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: "theirs", Amount: 4}.Build())
	if err != nil || res.Version != 2 || res.State.Balance != 4 {
		t.Errorf("the deposit to another process's open account = %+v, %v; want version 2 and a balance of 4", res, err)
	}
}

// savers adds a savings stream type without inline callbacks to the
// fixture's app, with a deposit and a transfer between two of its streams.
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
		urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId))
	return deposit, move
}

// A stream taken for new that another process wrote is found out by every
// way a command appends: alone in one batch, with a command id, and beside
// a second stream.
func TestAStreamWronglyTakenForNewIsDecidedOnItsEvents(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	deposit, move := savers(f)
	f.migrate(t)
	other := newFixtureFor(f.db, f.another)
	theirs, _ := savers(other)
	ctx := t.Context()
	save := func(c *urdr.Command[Account, *testv1.LimitedDepositRequest], id string, amount int64, commandID string) urdr.Result[Account] {
		t.Helper()
		res, err := c.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: id, Amount: amount, CommandId: commandID}.Build())
		if err != nil {
			t.Fatalf("the deposit to %s: %v", id, err)
		}
		return res
	}
	for _, commandID := range []string{"", "k1"} {
		for i := range 9 {
			save(deposit, fmt.Sprintf("new-%s-%d", commandID, i), 1, "")
		}
		id := "theirs-" + commandID
		save(theirs, id, 5, "")
		res := save(deposit, id, 2, commandID)
		if res.Version != 2 || res.State.Balance != 7 {
			t.Errorf("the deposit with the id %q to another process's stream = %+v, want version 2 and a balance of 7", commandID, res)
		}
		if commandID != "" {
			if again := save(deposit, id, 2, commandID); again.Token != res.Token || again.Version != 2 {
				t.Errorf("the deposit sent again = %+v, want the first result %+v", again, res)
			}
		}
		if res := save(deposit, id, 1, ""); res.Version != 3 || res.State.Balance != 8 {
			t.Errorf("the next deposit to it = %+v, want version 3 and a balance of 8", res)
		}
	}

	// The transfer keeps its source and creates each stream it moves to.
	save(deposit, "source", 100, "")
	for i := range 9 {
		if _, err := move.Execute(ctx, transferReq("source", fmt.Sprintf("to-%d", i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	save(theirs, "theirs-to", 5, "")
	req := transferReq("source", "theirs-to", 2)
	req.SetCommandId("m1")
	res, err := move.Execute(ctx, req)
	if err != nil || !slices.Equal(res.Versions, []uint64{11, 2}) || res.State.A.Balance != 89 || res.State.B.Balance != 7 {
		t.Errorf("the transfer to another process's stream = %+v, %v; want versions 11 and 2 and balances of 89 and 7", res, err)
	}
	again, err := move.Execute(ctx, req)
	if err != nil || again.Token != res.Token {
		t.Errorf("the transfer sent again = %+v, %v; want the first result %+v", again, err, res)
	}
	if res := save(deposit, "theirs-to", 1, ""); res.Version != 3 || res.State.Balance != 8 {
		t.Errorf("the deposit after the transfer = %+v, want version 3 and a balance of 8", res)
	}
}
