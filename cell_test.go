package urdr_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"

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
			t.Run("operators", func(t *testing.T) { cellOperators(t, fresh(t)) })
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

func cellOperators(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	app := urdr.ConnectClient(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	command := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	add := func(id string) string {
		t.Helper()
		resp, err := command.Execute(ctx, load.AddItemRequest_builder{CartId: "basket", CommandId: id, Sku: "tea", Quantity: 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return resp.Token
	}
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first := add("one")
	reactor := urdr.NewReactor(app, "fresh", urdr.WithNewEventsOnly())
	seen := make(chan string, 3)
	urdr.Observe(reactor, stream, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error { seen <- d.Position; return nil })
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	admin := httptest.NewServer(app.AdminHandler(urdr.AdminStreams(stream)))
	defer admin.Close()
	ops := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(admin.Client(), admin.URL)))
	if _, err := ops.PauseReactor(ctx, v.PauseReactorRequest_builder{Name: "fresh"}.Build()); err != nil {
		t.Fatal(err)
	}
	second := add("two")
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	status, err := ops.GetStatus(ctx, &v.GetStatusRequest{})
	if err != nil || len(status.GetReactors()) != 1 || !status.GetReactors()[0].GetPaused() || status.GetReactors()[0].GetBehind() != 1 {
		t.Fatal(status, err)
	}
	if _, err := ops.ResumeReactor(ctx, v.ResumeReactorRequest_builder{Name: "fresh"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := reactor.Await(ctx, second); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || <-seen != second {
		t.Fatal("new subscriber started at wrong position")
	}
	event, err := ops.GetEvent(ctx, v.GetEventRequest_builder{EventKey: first}.Build())
	if err != nil || event.GetEvent().GetEvent().GetEventKey() != first {
		t.Fatal(event, err)
	}
	activity, err := ops.GetActivity(ctx, &v.GetActivityRequest{})
	if err != nil || activity.GetTotalEvents() != 2 {
		t.Fatal(activity, err)
	}
	watch, err := ops.WatchEvents(ctx, v.WatchEventsRequest_builder{Latest: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close() }()
	latest, err := watch.Receive()
	if err != nil || latest.GetEvent().GetEvent().GetEventKey() != second {
		t.Fatal(latest, err)
	}
	if checkpoint, err := watch.Receive(); err != nil || checkpoint.GetCursor() != latest.GetCursor() {
		t.Fatal(checkpoint, err)
	}
	third := add("three")
	next, err := watch.Receive()
	if err != nil || next.GetEvent().GetEvent().GetEventKey() != third {
		t.Fatal(next, err)
	}
	server := httptest.NewServer(app.Handler(urdr.ServeEvents(stream)))
	defer server.Close()
	external := urdrv1connect.NewEventServiceClient(connect.NewClient(connecthttp.NewTransport(server.Client(), server.URL)))
	sub, err := external.Subscribe(ctx, v.SubscribeRequest_builder{Cursor: latest.GetCursor()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	published, err := sub.Receive()
	if err != nil || published.GetEvent().GetEventKey() != third {
		t.Fatal(published, err)
	}
}
