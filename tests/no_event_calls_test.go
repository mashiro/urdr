package urdr_test

import (
	"context"
	"slices"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// A command that decides no events gives the inline callbacks of its stream
// nothing to apply, so its transaction is one round trip: no COMMIT of its
// own after the callbacks.
func TestACommandWithoutEventsOnAStreamWithInlineCallbacksIsOneRoundTrip(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	nothing := urdr.NewCommand(tr.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(Account, context.Context, *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
			return nil, nil
		})
	tr.migrate(t)
	ctx := t.Context()
	if _, err := tr.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	req := func() *testv1.LimitedDepositRequest {
		return testv1.LimitedDepositRequest_builder{AccountId: "1"}.Build()
	}
	// Twice before the ones that are looked at: a statement not yet prepared
	// on the connection costs a round trip of its own.
	for _, id := range []string{"", "", "w1", "w2"} {
		if _, err := nothing.Execute(ctx, withID(req(), id)); err != nil {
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
	const name = "urdr.command urdrtest.v1.LimitedDepositRequest"
	for _, id := range []string{"", "n1"} {
		before := len(tr.named(name))
		res, err := nothing.Execute(ctx, withID(req(), id))
		if err != nil || res.Version != 1 {
			t.Fatalf("the command with the id %q = %+v, %v; want version 1", id, res, err)
		}
		if got, want := under(tr.named(name)[before]), []string{"batch start"}; !slices.Equal(got, want) {
			t.Errorf("the command with the id %q ran %q, want %q", id, got, want)
		}
	}
}
