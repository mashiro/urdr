package urdr_test

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// A process that acknowledged a prefix gives up its grant with the error.
// Another process may finish the rest, so the first one retries nothing.
func TestErrIsNilOnceAnotherProcessTookOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		cell := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
		open := func(handle func(version uint64) error) (*urdr.App, *urdr.Action, *urdr.Command[loadcart.State, *load.AddItemRequest]) {
			app := urdr.New(cell)
			carts := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
			r := urdr.NewAction(app, "mailer")
			reacting.OnEvery(r, carts, "mailer", func(_ context.Context, e reacting.Event[*load.CartEvent]) error { return handle(e.Version) })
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

		s, err := ops.ReadStatus(ctx, broken)
		if err != nil || s.Groups[0].Behind != 0 {
			t.Fatalf("status = %+v, %v, want nothing unread", s, err)
		}
		if err := mailer.Err(); err != nil {
			t.Errorf("Err = %v, want nil after the other process handled the event", err)
		}
	})
}

// A worker that gave up a failed shard may handle another shard first. The
// failed event still waits for its retry.
func TestErrStaysWhileTheWorkerHandlesAnotherShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		cell := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 2})
		app := urdr.New(cell)
		carts := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
		add := load.NewLoadServiceAddItemCommand(carts, loadcart.State.Add)
		// The memory Cell offers shard 0 first.
		var ids [2]string
		for i := 0; ids[0] == "" || ids[1] == ""; i++ {
			id := strconv.Itoa(i)
			ids[store.Shard(store.StreamRef{Type: "cart", ID: id}, 2)] = id
		}
		slow, failing := ids[0], ids[1]
		failed, busy, finish := make(chan struct{}, 100), make(chan struct{}), make(chan struct{})
		var repaired atomic.Bool
		mailer := urdr.NewAction(app, "mailer", urdr.WithWorkers(1))
		reacting.OnEvery(mailer, carts, "mailer", func(_ context.Context, e reacting.Event[*load.CartEvent]) error {
			switch {
			case e.ID == slow:
				close(busy)
				<-finish
			case e.Version == 2 && !repaired.Load():
				failed <- struct{}{}
				return errors.New("down")
			}
			return nil
		})
		if err := app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		execute := func(id, commandID string) {
			t.Helper()
			if _, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: id, CommandId: commandID, Sku: "x", Quantity: 1}.Build()); err != nil {
				t.Fatal(err)
			}
		}
		execute(failing, "1")
		execute(failing, "2")
		urdrtest.Run(t, app)
		<-failed
		execute(slow, "1")
		<-busy
		time.Sleep(5 * time.Second)
		if mailer.Err() == nil {
			t.Error("Err is nil while the failed event waits behind another shard")
		}
		repaired.Store(true)
		close(finish)
		time.Sleep(time.Minute)
		if err := mailer.Err(); err != nil {
			t.Errorf("Err = %v, want nil after the retry passed", err)
		}
	})
}
