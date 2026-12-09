package cart_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// client serves the example on a fresh database and returns a client for
// it, and the app.
func serve(t *testing.T) (cartv1connect.CartServiceClient, *urdr.App) {
	t.Helper()
	app, services, err := cart.New(t.Context(), postgres.New(postgrestest.Pool(t)))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	srv := httptest.NewServer(app.Handler(services...))
	t.Cleanup(srv.Close)
	return cartv1connect.NewCartServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))), app
}

func client(t *testing.T) cartv1connect.CartServiceClient {
	t.Helper()
	c, _ := serve(t)
	return c
}

func addItem(cartID, sku string, quantity int32) *cartv1.AddItemRequest {
	return cartv1.AddItemRequest_builder{CartId: cartID, Sku: sku, Quantity: quantity}.Build()
}

func TestCart(t *testing.T) {
	t.Parallel()
	c := client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := c.AddItem(ctx, addItem("42", "apple", 2)); err != nil {
		t.Fatal(err)
	}
	req := addItem("42", "pear", 1)
	req.SetCommandId("add-pear")
	added, err := c.AddItem(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// A retry of the same request adds nothing.
	if _, err := c.AddItem(ctx, req); err != nil {
		t.Fatal(err)
	}

	// The cart is read from its state: current as soon as the command returns.
	got, err := c.GetCart(ctx, cartv1.GetCartRequest_builder{CartId: "42"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if lines := got.GetLines(); len(lines) != 2 || lines["apple"] != 2 || lines["pear"] != 1 || got.GetVersion() != added.GetVersion() {
		t.Errorf("cart = %v, want apple 2 and pear 1 at version %d", got, added.GetVersion())
	}
	_, err = c.GetCart(ctx, cartv1.GetCartRequest_builder{CartId: "43"}.Build())
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("reading a cart with no events: %v, want not_found", err)
	}

	// The totals are projected in the background: read after the command.
	totals, err := c.GetTotals(ctx, cartv1.GetTotalsRequest_builder{CartId: "42", After: added.GetToken()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if items := totals.GetItems(); items != 3 {
		t.Errorf("items = %d, want 3", items)
	}

	// Removing an item from the cart as it was before the pear was added: someone
	// changed it since, so it is not removed.
	_, err = c.RemoveItem(ctx, cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple", ExpectedVersion: got.GetVersion() - 1}.Build())
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("removing from an older version: %v, want aborted", err)
	}
	removed, err := c.RemoveItem(ctx, cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple", ExpectedVersion: got.GetVersion()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if v := removed.GetVersion(); v != 3 {
		t.Errorf("version = %d, want 3", v)
	}
	totals, err = c.GetTotals(ctx, cartv1.GetTotalsRequest_builder{CartId: "42", After: removed.GetToken()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if items := totals.GetItems(); items != 1 {
		t.Errorf("items = %d, want 1", items)
	}
}

// CreateCart makes up the cart's id, which a repeat of the request keeps.
func TestCreateCartMakesUpAnID(t *testing.T) {
	t.Parallel()
	c := client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := cartv1.CreateCartRequest_builder{CommandId: "create-1"}.Build()
	created, err := c.CreateCart(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if created.GetCartId() == "" || created.GetVersion() != 1 {
		t.Fatalf("response = %v, want a cart id at version 1", created)
	}
	again, err := c.CreateCart(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if again.GetCartId() != created.GetCartId() {
		t.Errorf("a repeat created %s, want %s again", again.GetCartId(), created.GetCartId())
	}
	// The cart is there: its totals start at 0, and creating it again is refused.
	totals, err := c.GetTotals(ctx, cartv1.GetTotalsRequest_builder{CartId: created.GetCartId(), After: created.GetToken()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if totals.GetItems() != 0 {
		t.Errorf("items = %d, want 0", totals.GetItems())
	}
	_, err = c.CreateCart(ctx, cartv1.CreateCartRequest_builder{CartId: created.GetCartId()}.Build())
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("creating the cart again: %v, want failed_precondition", err)
	}
}

func TestCartRejections(t *testing.T) {
	t.Parallel()
	c := client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := c.AddItem(ctx, addItem("42", "apple", 0))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("adding nothing: %v, want invalid_argument", err)
	}
	_, err = c.RemoveItem(ctx, cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple"}.Build())
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("removing a missing item: %v, want failed_precondition", err)
	}
}

func TestCartTotalsSettle(t *testing.T) {
	t.Parallel()
	c, app := serve(t)
	ctx := t.Context()
	for _, sku := range []string{"apple", "pear"} {
		if _, err := c.AddItem(ctx, addItem("7", sku, 2)); err != nil {
			t.Fatal(err)
		}
	}
	// Waits for every background projection, without passing positions.
	urdrtest.Settle(t, app)
	totals, err := c.GetTotals(ctx, cartv1.GetTotalsRequest_builder{CartId: "7"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if items := totals.GetItems(); items != 4 {
		t.Errorf("items = %d, want 4", items)
	}
}

func TestListCartsPageByPage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := client(t)
	for _, id := range []string{"c", "a", "b"} {
		if _, err := c.AddItem(ctx, addItem(id, "apple", 2)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.AddItem(ctx, addItem("a", "pear", 1)); err != nil {
		t.Fatal(err)
	}

	batch, err := c.GetCarts(ctx, cartv1.GetCartsRequest_builder{CartIds: []string{"b", "missing", "a", "b"}}.Build())
	if err != nil || len(batch.GetCarts()) != 2 || batch.GetCarts()["a"].GetItems() != 3 {
		t.Fatalf("batch=%v err=%v", batch, err)
	}
	var ids []string
	token := ""
	for {
		page, err := c.ListCarts(ctx, cartv1.ListCartsRequest_builder{PageSize: 2, PageToken: token}.Build())
		if err != nil {
			t.Fatal(err)
		}
		for _, cart := range page.GetCarts() {
			ids = append(ids, cart.GetCartId())
			if cart.GetCartId() == "a" && (cart.GetLines() != 2 || cart.GetItems() != 3) {
				t.Errorf("cart a = %v, want 2 lines of 3 items", cart)
			}
		}
		if token = page.GetNextPageToken(); token == "" {
			break
		}
	}
	if strings.Join(ids, ",") != "a,b,c" {
		t.Errorf("carts = %v, want a, b and c", ids)
	}
}
