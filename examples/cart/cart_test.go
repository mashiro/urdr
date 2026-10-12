package cart_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/internal/pgtest"
)

// client serves the example on a fresh database and returns a client for it.
func client(t *testing.T) cartv1connect.CartServiceClient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	db := pgtest.DB(t)
	app, server, err := cart.New(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()
	mux := http.NewServeMux()
	mux.Handle(cartv1connect.NewCartServiceHandler(server))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		srv.Close()
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return cartv1connect.NewCartServiceClient(srv.Client(), srv.URL)
}

func addItem(cartID, sku string, quantity int32) *connect.Request[cartv1.AddItemRequest] {
	return connect.NewRequest(cartv1.AddItemRequest_builder{CartId: cartID, Sku: sku, Quantity: quantity}.Build())
}

func TestCart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := client(t)

	if _, err := c.AddItem(ctx, addItem("42", "apple", 2)); err != nil {
		t.Fatal(err)
	}
	req := addItem("42", "pear", 1)
	req.Header().Set("Idempotency-Key", "add-pear")
	added, err := c.AddItem(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// A retry of the same request adds nothing.
	if _, err := c.AddItem(ctx, req); err != nil {
		t.Fatal(err)
	}

	// The lines are projected inline: current as soon as the command returns.
	got, err := c.GetCart(ctx, connect.NewRequest(cartv1.GetCartRequest_builder{CartId: "42"}.Build()))
	if err != nil {
		t.Fatal(err)
	}
	if lines := got.Msg.GetLines(); len(lines) != 2 || lines["apple"] != 2 || lines["pear"] != 1 {
		t.Errorf("lines = %v, want apple 2 and pear 1", lines)
	}

	// The totals are projected in the background: read after the command.
	totalsReq := connect.NewRequest(cartv1.GetTotalsRequest_builder{CartId: "42"}.Build())
	totalsReq.Header().Set("Urdr-Position", strconv.FormatUint(added.Msg.GetPosition(), 10))
	totals, err := c.GetTotals(ctx, totalsReq)
	if err != nil {
		t.Fatal(err)
	}
	if items := totals.Msg.GetItems(); items != 3 {
		t.Errorf("items = %d, want 3", items)
	}

	removed, err := c.RemoveItem(ctx, connect.NewRequest(cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple"}.Build()))
	if err != nil {
		t.Fatal(err)
	}
	if v := removed.Msg.GetVersion(); v != 3 {
		t.Errorf("version = %d, want 3", v)
	}
	totalsReq.Header().Set("Urdr-Position", strconv.FormatUint(removed.Msg.GetPosition(), 10))
	totals, err = c.GetTotals(ctx, totalsReq)
	if err != nil {
		t.Fatal(err)
	}
	if items := totals.Msg.GetItems(); items != 1 {
		t.Errorf("items = %d, want 1", items)
	}
}

func TestCartRejections(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := client(t)

	_, err := c.AddItem(ctx, addItem("42", "apple", 0))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("adding nothing: %v, want invalid_argument", err)
	}
	_, err = c.RemoveItem(ctx, connect.NewRequest(cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple"}.Build()))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("removing a missing item: %v, want failed_precondition", err)
	}
}
