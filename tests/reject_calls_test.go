package urdr_test

import (
	"testing"

	"connectrpc.com/connect/v2"
)

// A command with an id that is rejected on the state the process keeps
// records its rejection in one round trip, which also checks that the
// stream is where the kept state has it. Sent again, it gets the recorded
// rejection in one round trip too.
func TestARejectionOnKeptStateIsOneRoundTrip(t *testing.T) {
	t.Parallel()
	tr := newTracedOn(t, sqlTraced)
	tr.migrate(t)
	ctx := t.Context()
	// Twice before the ones that are looked at: a statement not yet
	// prepared on the connection costs a round trip of its own.
	if _, err := tr.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"w1", "w2", "w1", "w2"} {
		_, err := tr.withdraw.Execute(ctx, withID(withdrawReq("1", 50), id))
		wantCode(t, err, connect.CodeFailedPrecondition)
	}
	const name = "urdr.command urdrtest.v1.WithdrawRequest"
	for _, what := range []string{"rejected", "sent again"} {
		before := len(tr.named(name))
		_, err := tr.withdraw.Execute(ctx, withID(withdrawReq("1", 50), "r1"))
		wantCode(t, err, connect.CodeFailedPrecondition)
		if got := statementsUnder(tr, tr.named(name)[before]); len(got) != 1 {
			t.Errorf("the command %s ran %q, want one database call", what, got)
		}
	}
}

// The rejection is not recorded when another process has changed the
// stream since: the command is decided again on the stream as it is.
func TestARejectionOnStaleKeptStateIsDecidedAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	other := newFixtureFor(f.db, f.another)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := other.deposit.Execute(ctx, depositReq("1", 100)); err != nil {
		t.Fatal(err)
	}
	// This process keeps a balance of 5, which the withdrawal exceeds.
	res, err := f.withdraw.Execute(ctx, withID(withdrawReq("1", 50), "w"))
	if err != nil || res.State.Balance != 55 {
		t.Fatalf("the withdrawal = %+v, %v; want it decided on the balance of 105", res, err)
	}
	// And the id holds its success.
	again, err := f.withdraw.Execute(ctx, withID(withdrawReq("1", 50), "w"))
	if err != nil || again.Version != res.Version {
		t.Errorf("the withdrawal sent again = %+v, %v; want the first result", again, err)
	}
}
