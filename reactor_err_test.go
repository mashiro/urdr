package urdr_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/urdrtest"
)

// A process that acknowledged a prefix gives up its grant with the error.
// Another process may finish the rest, so the first one retries nothing.
func TestErrIsNilOnceAnotherProcessTookOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		cell := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
		open := func(handle func(version uint64) error) (*urdr.App, *urdr.Reactor, *urdr.Command[loadcart.State, *load.AddItemRequest]) {
			app := urdr.New(cell)
			carts := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
			r := urdr.NewReactor(app, "mailer")
			urdr.React(r, carts, func(_ context.Context, e urdr.Reaction[*load.CartEvent]) error { return handle(e.Version) })
			return app, r, load.NewLoadServiceAddItemCommand(carts, loadcart.State.Add)
		}
		failed := make(chan struct{}, 100)
		broken, mailer, add := open(func(version uint64) error {
			if version == 2 {
				failed <- struct{}{}
				return errors.New("only this process fails")
			}
			return nil
		})
		healthy, _, _ := open(func(uint64) error { return nil })
		if err := broken.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			if _, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: "a", CommandId: strconv.Itoa(i), Sku: "x", Quantity: 1}.Build()); err != nil {
				t.Fatal(err)
			}
		}
		urdrtest.Run(t, broken)
		<-failed
		synctest.Wait()
		if mailer.Err() == nil {
			t.Fatal("Err is nil while the event waits for its retry")
		}
		urdrtest.Run(t, healthy)
		time.Sleep(time.Minute)

		s, err := broken.Status(ctx)
		if err != nil || s.Reactors[0].Behind != 0 {
			t.Fatalf("status = %+v, %v, want nothing unread", s, err)
		}
		if err := mailer.Err(); err != nil {
			t.Errorf("Err = %v, want nil after the other process handled the event", err)
		}
	})
}
