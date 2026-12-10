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
