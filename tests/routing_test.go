package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr/examples/cart"
	v1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/routing"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestUnavailableCellDoesNotStopAnotherCell(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	directory := postgrestest.Open(t)
	clients := map[string]cartv1connect.CartServiceClient{}
	servers := map[string]*httptest.Server{}
	for _, name := range []string{"a", "b"} {
		app, services, err := cart.New(ctx, postgrestest.Open(t))
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(app.Handler(services...))
		defer server.Close()
		servers[name] = server
		clients[name] = cartv1connect.NewCartServiceClient(connect.NewClient(connecthttp.NewTransport(&http.Client{Timeout: time.Second}, server.URL)))
		if _, err := directory.ResolveRoute(ctx, "carts", name, name); err != nil {
			t.Fatal(err)
		}
	}
	router := routing.New(directory, "carts", clients)
	create := routing.Bind(router, (*v1.CreateCartRequest).GetCartId, cartv1connect.CartServiceClient.CreateCart)
	add := routing.Bind(router, (*v1.AddItemRequest).GetCartId, cartv1connect.CartServiceClient.AddItem)
	get := routing.Bind(router, (*v1.GetCartRequest).GetCartId, cartv1connect.CartServiceClient.GetCart)
	for _, name := range []string{"a", "b"} {
		if _, err := create(ctx, v1.CreateCartRequest_builder{CartId: name}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	servers["a"].Close()
	if _, err := add(ctx, v1.AddItemRequest_builder{CartId: "a", Sku: "sku", Quantity: 1}.Build()); err == nil {
		t.Fatal("unavailable cell succeeded")
	}
	if _, err := add(ctx, v1.AddItemRequest_builder{CartId: "b", Sku: "sku", Quantity: 1}.Build()); err != nil {
		t.Fatal(err)
	}
	result, err := get(ctx, v1.GetCartRequest_builder{CartId: "b"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if result.GetLines()["sku"] != 1 {
		t.Fatalf("healthy cell lost write: %v", result)
	}
}
