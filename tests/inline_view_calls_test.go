package urdr_test

import (
	"context"
	"slices"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// A command whose stream has an inline view that reads its row, beside an
// inline SQL projection, sends what both write together with COMMIT: the
// batch that begins and appends, the view's read, and the batch that
// commits.
func TestWritesOfInlineViewsAndProjectionsTravelWithCommit(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	totals := urdr.NewView(tr.app, "deposit_totals", urdr.InlineMode[*testv1.DomainTotalsView]())
	urdr.ProjectEvent(totals, tr.accounts, (*testv1.AccountEvent).GetDeposited,
		func(_ context.Context, w *urdr.ViewTx[*testv1.DomainTotalsView], e urdr.Envelope[*testv1.AccountEvent], ev *testv1.Deposited) error {
			w.Update("all", func(cur *testv1.DomainTotalsView) *testv1.DomainTotalsView {
				return testv1.DomainTotalsView_builder{Domain: "all", TotalBalance: cur.GetTotalBalance() + ev.GetAmount()}.Build()
			})
			return nil
		})
	tr.migrate(t)
	ctx := t.Context()
	// Twice before the one that is looked at: a statement not yet prepared
	// on the connection costs a round trip of its own.
	for range 2 {
		if _, err := tr.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	before := len(tr.named("urdr.command urdrtest.v1.DepositRequest"))
	if _, err := tr.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	command := tr.named("urdr.command urdrtest.v1.DepositRequest")[before]
	under := func(parent sdktrace.ReadOnlySpan) (out []string) {
		for _, s := range tr.spans.Ended() {
			if s.InstrumentationScope().Name == "github.com/exaring/otelpgx" && s.Parent().SpanID() == parent.SpanContext().SpanID() &&
				s.Name() != "pool.acquire" {
				out = append(out, s.Name())
			}
		}
		return out
	}
	if got, want := under(command), []string{"batch start", "SELECT", "batch start"}; !slices.Equal(got, want) {
		t.Errorf("the command ran %q, want %q", got, want)
	}
	got, ok, err := totals.Get(ctx, "all")
	if err != nil || !ok || got.GetTotalBalance() != 7 {
		t.Errorf("the view's row = %v, %v, %v; want a total of 7", got, ok, err)
	}
	if b := tr.balance(t, "1"); b != 7 {
		t.Errorf("the projection's balance = %d, want 7", b)
	}
}
