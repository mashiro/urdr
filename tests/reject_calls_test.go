package urdr_test

import (
	"testing"
)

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
