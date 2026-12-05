package cart_test

import (
	"fmt"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// An audit view reads a cart's latest events a page at a time, newest
// first, without loading the whole stream.
func TestHistoryBeforePagesTheLatestEvents(t *testing.T) {
	t.Parallel()
	app := urdr.New(postgres.New(postgrestest.Pool(t)))
	carts := urdr.NewStream[cart.Cart, *cartv1.CartEvent](app, "cart")
	add := cartv1.NewCartServiceAddItemCommand(carts, cart.Cart.AddItem)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		req := cartv1.AddItemRequest_builder{CartId: "1", Sku: fmt.Sprintf("sku-%d", i), Quantity: 1}.Build()
		if _, err := add.Execute(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	latest, err := carts.HistoryBefore(t.Context(), "1", 0, 2)
	if err != nil || len(latest.Events) != 2 || latest.Events[0].Version != 3 || latest.Events[1].Version != 2 || !latest.More {
		t.Fatalf("latest page = %+v, %v", latest, err)
	}
	older, err := carts.HistoryBefore(t.Context(), "1", latest.Next, 2)
	if err != nil || len(older.Events) != 1 || older.Events[0].Version != 1 || older.More {
		t.Fatalf("older page = %+v, %v", older, err)
	}
}
