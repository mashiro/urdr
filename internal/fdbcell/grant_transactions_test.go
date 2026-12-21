package fdbcell

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/fdbtest"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/urdrtest"
)

// Route grants and state reads through a second handle on the same domain.
// This isolates their transaction count from unrelated App.Run workers.
type countedGrants struct {
	*client
	logposition.Log
	reads *client
}

func (c countedGrants) SubscriberProgress(context.Context, []string) ([]urdr.Progress, error) {
	return nil, nil
}

func (c countedGrants) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	return c.reads.PullDelivery(ctx, r)
}

func (c countedGrants) GetState(ctx context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	if r.GetSubscriber() != "items" {
		return c.client.GetState(ctx, r)
	}
	return c.reads.GetState(ctx, r)
}

func TestGrantTransactionCount(t *testing.T) {
	fdbtest.RequireClusters(t)
	for _, state := range []string{"healthy", "failure", "skip", "both"} {
		t.Run(state, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			name := rand.Text()
			open := func() *client {
				g, err := Open("/tmp/4500.cluster", name, name, 1, "cart")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = g.Close() })
				return g.Client()
			}
			c := countedGrants{open(), logposition.Versionstamp(name, 1), open()}
			app := urdr.New(c)
			stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
			add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
			reactor := urdr.NewReactor(app, "items")
			counter := &pollCounter{Transactor: c.reads.db}
			first := make(chan int64, 1)
			urdr.ObserveBatch(reactor, stream, func(_ context.Context, batch []urdr.Delivery[*load.CartEvent]) error {
				select {
				case first <- counter.n.Load():
				default:
				}
				return nil
			})
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			write := func(id string) string {
				out, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: id, CommandId: "cmd", Sku: "tea", Quantity: 1}.Build())
				if err != nil {
					t.Fatal(err)
				}
				return out.Token
			}
			skipped, active := write("a"), write("b")
			if state == "skip" || state == "both" {
				if err := c.applyPollTest(ctx, cellstate.Put(cellstate.SkipKey("items", skipped), cellstate.Skipped{Position: skipped}, 0)); err != nil {
					t.Fatal(err)
				}
			}
			if state == "failure" || state == "both" {
				if err := c.applyPollTest(ctx, cellstate.Put(cellstate.Failing("items"), cellstate.Failure{Position: active}, 0)); err != nil {
					t.Fatal(err)
				}
			}
			// Keep periodic audit and its asynchronous purge out of the count.
			deadline, _ := ctx.Deadline()
			c.reads.nextPurgeAt.Store(deadline.UnixNano())
			if err := c.reads.ensureAudit(ctx); err != nil {
				t.Fatal(err)
			}
			c.reads.db = counter
			urdrtest.Run(t, app)
			select {
			case n := <-first:
				if n != 1 {
					t.Fatalf("first nonempty grant used %d FDB transactions, want 1", n)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
