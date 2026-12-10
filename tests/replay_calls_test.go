package urdr_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// A command with an id and no load function does not read its recorded
// outcome before it runs: the append's claim of the id tells a repeated
// command, which costs nothing of the first.
func TestACommandWithAnIdDoesNotReadItsOutcomeFirst(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	tr.migrate(t)
	ctx := t.Context()
	// Twice before the one that is looked at: a statement not yet prepared
	// on the connection costs a round trip of its own.
	for _, id := range []string{"w1", "w2"} {
		if _, err := tr.deposit.Execute(ctx, withID(depositReq("1", 1), id)); err != nil {
			t.Fatal(err)
		}
	}
	under := func(parent sdktrace.ReadOnlySpan) (out []string) {
		for _, s := range tr.spans.Ended() {
			if s.InstrumentationScope().Name == "github.com/exaring/otelpgx" && s.Parent().SpanID() == parent.SpanContext().SpanID() &&
				s.Name() != "pool.acquire" {
				out = append(out, s.Name())
			}
		}
		return out
	}
	const name = "urdr.command urdrtest.v1.DepositRequest"
	before := len(tr.named(name))
	first, err := tr.deposit.Execute(ctx, withID(depositReq("1", 5), "d1"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := under(tr.named(name)[before]), []string{"batch start", "batch start"}; !slices.Equal(got, want) {
		t.Errorf("the command ran %q, want %q", got, want)
	}
	before = len(tr.named(name))
	again, err := tr.deposit.Execute(ctx, withID(depositReq("1", 5), "d1"))
	// The stream has an inline callback, so COMMIT did not travel with the
	// refused claim: the transaction is rolled back. The refusal carried
	// the outcome, and the state at its version is of the events kept.
	if got, want := under(tr.named(name)[before]), []string{"batch start", "ROLLBACK"}; !slices.Equal(got, want) {
		t.Errorf("the command sent again ran %q, want %q", got, want)
	}
	if err != nil || again.Token != first.Token || again.Version != first.Version {
		t.Errorf("the command sent again = %+v, %v; want the first result %+v replayed", again, err, first)
	}
	if b := tr.balance(t, "1"); b != 7 {
		t.Errorf("balance = %d, want 7: the repeated command deposited nothing", b)
	}
}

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
	tr := newTracedOn(t, sqlTraced)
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
	const name = "urdr.command urdrtest.v1.LimitedDepositRequest"
	// Once before the one that is looked at, for the statements not yet
	// prepared on the connection.
	for _, want := range [][]string{nil, {"batch start"}} {
		before := len(tr.named(name))
		again, err := deposit.Execute(ctx, req(1, "d1"))
		if err != nil || again.Token != first.Token || again.Version != 3 || again.State.Balance != 3 {
			t.Fatalf("the command sent again = %+v, %v; want the first result %+v", again, err, first)
		}
		if got := statementsUnder(tr, tr.named(name)[before]); want != nil && !slices.Equal(got, want) {
			t.Errorf("the command sent again ran %q, want %q", got, want)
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
	before := len(tr.named(name))
	again, err := deposit.Execute(ctx, req(1, "d1"))
	if err != nil || again.Version != 3 || again.State.Balance != 3 {
		t.Errorf("the command sent again after a later event = %+v, %v; want version 3 and a balance of 3", again, err)
	}
	if got, want := statementsUnder(tr, tr.named(name)[before]), []string{"batch start"}; !slices.Equal(got, want) {
		t.Errorf("the command sent again after a later event ran %q, want %q", got, want)
	}
}

// A command with a load function does not read its outcome first either:
// the load runs again for a command sent again, which still gets its first
// result, also when the load fails or decides otherwise then.
func TestACommandWithALoadFunctionDoesNotReadItsOutcomeFirst(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	var loads atomic.Int32
	var fail atomic.Pointer[error]
	deposit := urdr.NewCommandWith(tr.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(context.Context, *testv1.LimitedDepositRequest) (limit, error) {
			loads.Add(1)
			if err := fail.Load(); err != nil {
				return limit{}, *err
			}
			return limit{Max: 100}, nil
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	tr.migrate(t)
	ctx := t.Context()
	const name = "urdr.command urdrtest.v1.LimitedDepositRequest"
	var first urdr.Result[Account]
	for _, id := range []string{"w1", "w2", "d1"} {
		before := len(tr.named(name))
		res, err := deposit.Execute(ctx, withID(limitedReq("1", 1), id))
		if err != nil {
			t.Fatal(err)
		}
		first = res
		if got, want := statementsUnder(tr, tr.named(name)[before]), []string{"batch start", "batch start"}; id == "d1" && !slices.Equal(got, want) {
			t.Errorf("the command ran %q, want %q", got, want)
		}
	}
	unavailable, gone := errors.New("the limits service is down"), error(connect.NewError(connect.CodeNotFound, "no such customer"))
	for _, failure := range []*error{nil, &unavailable, &gone} {
		fail.Store(failure)
		again, err := deposit.Execute(ctx, withID(limitedReq("1", 1), "d1"))
		if err != nil || again.Token != first.Token || again.Version != 3 {
			t.Errorf("the command sent again = %+v, %v; want the first result %+v", again, err, first)
		}
	}
	if got := loads.Load(); got != 6 {
		t.Errorf("loads = %d, want 6: one for each command, sent again or not", got)
	}
}
