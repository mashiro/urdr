package urdr_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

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
	again, err := tr.deposit.Execute(ctx, withID(depositReq("1", 5), "d1"))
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
