package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// A release that copies a relay loses no event,
// while the old release goes on with the first one until the new one has
// migrated.
func TestARelayCopiedFromAnotherMissesNothing(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	var before, after broker
	old, mailer := release(t, f, &before, urdr.WithHandlerVersion(1))
	run(t, old)
	first := deposits(t, f, 1, 2)
	if err := mailer.Await(awaitCtx(t), first.Token); err != nil {
		t.Fatal(err)
	}

	next := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](next, "account")
	// Registered first: Migrate reads the position before it hands over.
	reacting.NewRelay(next, "mailer", urdr.WithHandlerVersion(2))
	urdr.Publish(urdr.NewRelay(next, "receipts", &after, urdr.WithStart(urdr.FromRelay("mailer"))), accounts)
	if err := next.Migrate(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := range int64(10) {
		want = append(want, endOf(t, deposits(t, f, i+3).Token))
	}
	run(t, next)
	urdrtest.Settle(t, next)
	if got := ids(after.messages()); !slices.Equal(got, want) {
		t.Errorf("the new relay published %v, want the events after the split %v", got, want)
	}
	if got := ids(before.messages()); len(got) != 2 {
		t.Errorf("the old release published %v, want the 2 events before the split", got)
	}
}

// The position is taken before the old release is cut off, so that nothing
// it passes in between is missed.
func TestMigrateReadsPositionsBeforeItRaisesVersions(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	order := &startOrder{Cell: f.another()}
	app := urdr.New(order)
	// Each is registered before what it starts from.
	reacting.NewRelay(app, "third", urdr.WithStart(urdr.FromRelay("second")), urdr.WithHandlerVersion(3))
	reacting.NewRelay(app, "second", urdr.WithStart(urdr.FromRelay("first")))
	reacting.NewRelay(app, "first", urdr.WithHandlerVersion(2))
	f.migrate(t)
	deposits(t, f, 1)
	if err := app.Migrate(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
	want := []string{"first@0", "second@0", "third@0", "third@3", "first@2"}
	if !slices.Equal(order.starts, want) {
		t.Errorf("starts = %v, want %v", order.starts, want)
	}
}

func TestMigrateRefusesToStartFromARelayThatNeverRan(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	deposits(t, f, 1)
	app := urdr.New(f.another())
	reacting.NewRelay(app, "receipts", urdr.WithStart(urdr.FromRelay("mialer")))
	wantCode(t, app.Migrate(context.Background()), connect.CodeFailedPrecondition)
}

func TestMisusedStartsPanic(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for name, misuse := range map[string]func(){
		"no name": func() { urdr.FromRelay("") },
		"itself":  func() { reacting.NewRelay(f.app, "own", urdr.WithStart(urdr.FromRelay("own"))) },
		"a cycle": func() {
			app := urdr.New(f.another())
			reacting.NewRelay(app, "a", urdr.WithStart(urdr.FromRelay("b")))
			reacting.NewRelay(app, "b", urdr.WithStart(urdr.FromRelay("a")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("did not panic")
				}
			}()
			misuse()
		})
	}
}

// startOrder records the subscribers started and the versions they asked for.
type startOrder struct {
	urdr.Cell
	starts []string
}

func (c *startOrder) StartSubscriber(ctx context.Context, r *urdrv1.StartSubscriberRequest) (*urdrv1.StartSubscriberResponse, error) {
	c.starts = append(c.starts, fmt.Sprintf("%s@%d", r.GetSubscriber(), r.GetHandlerVersion()))
	return c.Cell.StartSubscriber(ctx, r)
}

// A wait says at once when the relay never gets a command's events, and
// when there are none to wait for.
func TestAwaitAnswersWithoutTheRelaysEvents(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	before := deposits(t, f, 1)
	app := urdr.New(f.another())
	tail := reacting.NewRelay(app, "tail", urdr.WithStart(urdr.FromNow()))
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	wantCode(t, tail.Await(ctx, before.Token), connect.CodeOutOfRange)
	query := urdr.AwaitQuery(tail, (*testv1.ListLedgerRequest).GetAfter,
		func(context.Context, *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
			return testv1.ListLedgerResponse_builder{}.Build(), nil
		})
	_, err := query(ctx, listLedgerReq("1", before.Token, "", 0))
	wantCode(t, err, connect.CodeOutOfRange)

	noop := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil })
	res, err := noop.Execute(ctx, testv1.NoopRequest_builder{AccountId: "1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if err := tail.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	wantCode(t, tail.Await(ctx, endOf(t, before.Token)), connect.CodeInvalidArgument)
}
