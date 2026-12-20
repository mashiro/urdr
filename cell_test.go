package urdr_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/cluster"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/urdrtest"
)

func TestMemoryCell(t *testing.T) {
	testCell(t, func(*testing.T) urdr.Cell { return urdrtest.NewCluster("cart") })
}

func testCell(t *testing.T, open func(*testing.T) urdr.Cell) {
	for _, mode := range []string{"direct", "http"} {
		t.Run(mode, func(t *testing.T) {
			fresh := func(t *testing.T) urdr.Cell {
				t.Helper()
				c := open(t)
				if mode == "direct" {
					return c
				}
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				srv := httptest.NewServer(cluster.Handler(c))
				t.Cleanup(srv.Close)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				return remote
			}
			t.Run("contract", func(t *testing.T) { celltest.Run(t, fresh(t)) })
			t.Run("app", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				app := urdr.ConnectClient(fresh(t))
				stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
				add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
				reactor := urdr.NewReactor(app, "items")
				seen := make(chan string, 1)
				urdr.Observe(reactor, stream, func(ctx context.Context, d urdr.Delivery[*load.CartEvent]) error {
					select {
					case seen <- d.Position:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				if err := app.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				urdrtest.Run(t, app)
				out, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: "cart", CommandId: "k", Sku: "tea", Quantity: 2}.Build())
				if err != nil || out.State.Lines["tea"] != 2 {
					t.Fatal(out, err)
				}
				if err := reactor.Await(ctx, out.Token); err != nil {
					t.Fatal(err)
				}
				urdrtest.Settle(t, app)
				if len(seen) != 1 || <-seen != out.Token {
					t.Fatal("wrong delivery")
				}
				var replayed []string
				err = stream.Replay(ctx, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
					replayed = append(replayed, d.Position)
					return nil
				})
				if err != nil || len(replayed) != 1 || replayed[0] != out.Token {
					t.Fatal(replayed, err)
				}
			})
		})
	}
}
