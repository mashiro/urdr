package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

func TestADeletedStreamIsGoneForGood(t *testing.T) { accountApps(t, testADeletedStreamIsGoneForGood) }

func testADeletedStreamIsGoneForGood(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.accounts.SnapshotEvery(1, "account-v1")
	ledger := urdr.NewReactor(f.app, "ledger")
	urdr.Observe(ledger, f.accounts, ledgerWriter(f.db))
	f.migrate(t, ledgerTable)

	last := deposits(t, f, 1, 2)
	if _, err := f.deposit.Execute(ctx, depositReq("2", 5)); err != nil {
		t.Fatal(err)
	}
	// The ledger has not seen the events yet.
	wantCode(t, f.accounts.Delete(ctx, "1"), connect.CodeFailedPrecondition)
	run(t, f.app)
	if err := ledger.Await(ctx, last.Token); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}

	if history, err := f.accounts.History(ctx, "1", 0, 0); err != nil || len(history.Events) != 0 {
		t.Errorf("history = %v, %v; want none", history.Events, err)
	}
	_, err := f.deposit.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
	// Other streams are untouched.
	if history, _ := f.accounts.History(ctx, "2", 0, 0); len(history.Events) != 1 {
		t.Errorf("account 2's history = %v, want its deposit", history.Events)
	}
	var snapshots int
	if err := f.db.QueryRow(ctx, `SELECT count(*) FROM urdr_snapshots WHERE stream_id = '1'`).Scan(&snapshots); err != nil {
		t.Fatal(err)
	}
	if snapshots != 0 {
		t.Errorf("snapshots = %d, want none", snapshots)
	}
}

// Retrying an event a reactor skipped, after its stream was deleted, clears
// the skipped entry: there is nothing left to react to.
func TestRetryingASkippedEventOfADeletedStreamClearsIt(t *testing.T) {
	accountApps(t, testRetryingASkippedEventOfADeletedStreamClearsIt)
}

func testRetryingASkippedEventOfADeletedStreamClearsIt(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	skipper := urdr.NewReactor(f.app, "skipper")
	urdr.React(skipper, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return urdr.Skip(errors.New("unlucky"))
	})
	f.migrate(t)
	run(t, f.app)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := skipper.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	if err := skipper.Retry(ctx, res.Token); err != nil {
		t.Fatalf("Retry = %v, want the entry cleared", err)
	}
	if skipped, _, err := skipper.Skipped(ctx, "", 100); err != nil || len(skipped) != 0 {
		t.Errorf("skipped = %v, %v; want none", skipped, err)
	}
}

// A command appending several events at once to a deleted stream is
// refused too, and one appending several to a live stream stores them in
// order.
func TestSeveralEventsAtOnceToADeletedStreamAreRefused(t *testing.T) {
	accountApps(t, testSeveralEventsAtOnceToADeletedStreamAreRefused)
}

func testSeveralEventsAtOnceToADeletedStreamAreRefused(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	// An app of its own: the fixture's binds DepositRequest already.
	var app *urdr.App
	if f.cell != nil {
		app = urdr.ConnectClient(f.cell)
	} else {
		app = urdr.New(f.another())
	}
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	twice := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId,
		func(_ Account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			deposited := testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build()}.Build()
			return []*testv1.AccountEvent{deposited, deposited}, nil
		})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := twice.Execute(ctx, depositReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 2 {
		t.Errorf("version = %d, want 2", res.Version)
	}
	history, err := accounts.History(ctx, "1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(history.Events) != 2 || history.Events[0].Version != 1 || history.Events[1].Version != 2 ||
		tokenKey(t, history.Events[0].Position).Shard != tokenKey(t, history.Events[1].Position).Shard || tokenKey(t, history.Events[0].Position).Seq >= tokenKey(t, history.Events[1].Position).Seq {
		t.Errorf("history = %v, want versions 1 and 2 in order", history.Events)
	}
	if err := accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	_, err = twice.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
}

// A command with an id that the handler rejects answers the same on a
// deleted stream whether its process reads the stream now, kept it from
// before the deletion, or kept that it had no events yet.
func TestARejectionOnAKeptStateOfADeletedStreamIsTheFreshOnes(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	// conditional counts the rejections a process records on the condition
	// that its streams are where it keeps them.
	var conditional atomic.Int64
	spied := func() store.Store { return rejectSpy{Store: f.another(), conditional: &conditional} }
	kept, empty, fresh := newFixtureFor(f.db, spied), newFixtureFor(f.db, spied), newFixtureFor(f.db, f.another)
	// One process keeps the stream without events, another with one.
	_, err := empty.withdraw.Execute(ctx, withdrawReq("1", 100))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := kept.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	outcome := func(f *fixture, id string) string {
		_, err := f.withdraw.Execute(ctx, withID(withdrawReq("1", 100), id))
		var recorded int
		if err := f.db.QueryRow(ctx, `SELECT count(*) FROM urdr_commands WHERE key = $1`, "app/"+id).Scan(&recorded); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%v (recorded %d)", err, recorded)
	}
	want := outcome(fresh, "w1")
	conditional.Store(0)
	if got := outcome(kept, "w2"); got != want {
		t.Errorf("on a state kept from before the deletion: %s, want as read now: %s", got, want)
	}
	// Both decided on what they kept first, or the test compares nothing.
	if n := conditional.Load(); n != 1 {
		t.Errorf("the process that kept the stream recorded %d rejections on its kept state, want its one try", n)
	}
	conditional.Store(0)
	if got := outcome(empty, "w3"); got != want {
		t.Errorf("on a kept stream without events: %s, want as read now: %s", got, want)
	}
	if n := conditional.Load(); n != 1 {
		t.Errorf("the process that kept the stream without events recorded %d rejections on its kept state, want its one try", n)
	}
}

// rejectSpy counts the rejections recorded on the condition of versions.
type rejectSpy struct {
	store.Store
	conditional *atomic.Int64
}

func (s rejectSpy) Reject(ctx context.Context, o store.Outcome, at []store.StreamVersion, retention time.Duration) error {
	if len(at) > 0 {
		s.conditional.Add(1)
	}
	return s.Store.Reject(ctx, o, at, retention)
}

// A process that keeps the events of a stream another process deleted
// answers the state at a version from them until a command of its own on
// the stream finds it deleted.
func TestTheKeptStateOfAStreamAnotherProcessDeletedGoesWithItsNextCommand(t *testing.T) {
	accountApps(t, testTheKeptStateOfAStreamAnotherProcessDeletedGoesWithItsNextCommand)
}

func testTheKeptStateOfAStreamAnotherProcessDeletedGoesWithItsNextCommand(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	kept := f.anotherProcess()
	for _, d := range []*fixture{f, kept} {
		if _, err := d.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	if state, at, err := kept.accounts.StateAt(ctx, "1", 2); err != nil || at != 2 || state.Balance != 20 {
		t.Errorf("the kept state at 2 = %+v at %d, %v; want the balance of 20 the process keeps", state, at, err)
	}
	// The latest state is read.
	if _, at, err := kept.accounts.StateAt(ctx, "1", 0); err != nil || at != 0 {
		t.Errorf("the latest state is at %d, %v; want no events", at, err)
	}
	_, err := kept.deposit.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
	_, _, err = kept.accounts.StateAt(ctx, "1", 2)
	wantCode(t, err, connect.CodeNotFound)
}
