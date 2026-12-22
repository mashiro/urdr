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
	"github.com/mashiro/urdr/urdrtest"
)

// A release that moves a handler to a reactor of its own loses no event,
// while the old release goes on with both handlers until the new one has
// migrated.
func TestAReactorSplitFromAnotherMissesNothing(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	var before, after reacted
	old, mailer := release(t, f, before.react, urdr.WithHandlerVersion(1))
	run(t, old)
	first := deposits(t, f, 1, 2)
	if err := mailer.Await(awaitCtx(t), first.Token); err != nil {
		t.Fatal(err)
	}

	next := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](next, "account")
	// Registered first: Migrate reads the position before it hands over.
	urdr.NewReactor(next, "mailer", urdr.WithHandlerVersion(2))
	urdr.React(urdr.NewReactor(next, "receipts", urdr.WithStart(urdr.FromReactor("mailer"))), accounts, after.react)
	if err := next.Migrate(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := range int64(10) {
		want = append(want, deposits(t, f, i+3).Token)
	}
	run(t, next)
	urdrtest.Settle(t, next)
	if got := after.to(); !slices.Equal(got, want) {
		t.Errorf("the new reactor reacted to %v, want the events after the split %v", got, want)
	}
	if got := before.to(); len(got) != 2 {
		t.Errorf("the old release reacted to %v, want the 2 events before the split", got)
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
	urdr.NewReactor(app, "third", urdr.WithStart(urdr.FromReactor("second")), urdr.WithHandlerVersion(3))
	urdr.NewReactor(app, "second", urdr.WithStart(urdr.FromReactor("first")))
	urdr.NewReactor(app, "first", urdr.WithHandlerVersion(2))
	f.migrate(t)
	deposits(t, f, 1)
	if err := app.Migrate(awaitCtx(t)); err != nil {
		t.Fatal(err)
	}
	want := []string{"first@0", "second@0", "third@0", "third@3", "second@0", "first@2"}
	if !slices.Equal(order.starts, want) {
		t.Errorf("starts = %v, want %v", order.starts, want)
	}
}

func TestMigrateRefusesToStartFromAReactorThatNeverRan(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	deposits(t, f, 1)
	app := urdr.New(f.another())
	urdr.NewReactor(app, "receipts", urdr.WithStart(urdr.FromReactor("mialer")))
	wantCode(t, app.Migrate(context.Background()), connect.CodeFailedPrecondition)
}

func TestMisusedStartsPanic(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for name, misuse := range map[string]func(){
		"no name": func() { urdr.FromReactor("") },
		"itself":  func() { urdr.NewReactor(f.app, "own", urdr.WithStart(urdr.FromReactor("own"))) },
		"a cycle": func() {
			app := urdr.New(f.another())
			urdr.NewReactor(app, "a", urdr.WithStart(urdr.FromReactor("b")))
			urdr.NewReactor(app, "b", urdr.WithStart(urdr.FromReactor("a")))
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
