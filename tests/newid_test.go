package urdr_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func TestACommandNamingNoIDCreatesAStream(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	open := f.open // generated with new_if_empty

	first, err := open.Execute(ctx, openReq("", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := open.Execute(ctx, openReq("", "b@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == "" || second.ID == "" || first.ID == second.ID {
		t.Fatalf("ids = %q, %q; want two new ones", first.ID, second.ID)
	}
	if first.Type != "account" || first.Version != 1 || second.Version != 1 {
		t.Errorf("results = %+v, %+v", first, second)
	}
	state, _, err := f.accounts.StateAt(ctx, first.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Open || state.Email != "a@example.com" {
		t.Errorf("state of %s = %+v, want it open as a@example.com", first.ID, state)
	}
	// A named id is used as it is.
	named, err := open.Execute(ctx, openReq("named", "c@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if named.ID != "named" {
		t.Errorf("id = %q, want named", named.ID)
	}
}

// A create sent again with the same command id gets the stream it created
// the first time, not a second one.
func TestARepeatedCreateGetsTheSameStream(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	open := f.open

	first, err := open.Execute(ctx, withID(openReq("", "a@example.com"), "k1"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := open.Execute(ctx, withID(openReq("", "a@example.com"), "k1"))
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != first.ID || again.Version != 1 || again.Token != first.Token || !again.State.Open {
		t.Errorf("repeat = %+v, want the first result %+v", again, first)
	}
	if n := countEvents(t, f.cell); n != 1 {
		t.Errorf("events = %d, want 1", n)
	}
	// A rejection is replayed too, naming the stream the run made up.
	if _, err := f.deposit.Execute(ctx, depositReq(first.ID, 5)); err != nil {
		t.Fatal(err)
	}
	rejected := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "not on a new account")
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId), urdr.WithNewID[*testv1.NoopRequest](urdr.NewID))
	for range 2 {
		_, err := rejected.Execute(ctx, testv1.NoopRequest_builder{CommandId: "k2"}.Build())
		wantCode(t, err, connect.CodeFailedPrecondition)
	}
}

// Only the stream whose field says so gets a new id.
func TestEachOfTwoStreamsHasItsNewID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	move := newTransfer(f) // new_if_empty on to_id alone
	f.migrate(t)
	_, err := move.Execute(ctx, transferReq("", "b", 0))
	wantCode(t, err, connect.CodeInvalidArgument)
	if n := countEvents(t, f.cell); n != 0 {
		t.Errorf("events = %d, want none from a transfer from no account", n)
	}
	res, err := move.Execute(ctx, transferReq("a", "", 0))
	if err != nil {
		t.Fatal(err)
	}
	if res.IDs[0] != "a" || res.IDs[1] == "" {
		t.Errorf("ids = %v, want a and a new one", res.IDs)
	}
}
