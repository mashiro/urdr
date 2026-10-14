package cart_test

import (
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// The handlers, given events and a command, without a database.

func added(sku string, quantity int32) *cartv1.CartEvent {
	return cartv1.CartEvent_builder{ItemAdded: cartv1.ItemAdded_builder{Sku: sku, Quantity: quantity}.Build()}.Build()
}

func removed(sku string, quantity int32) *cartv1.CartEvent {
	return cartv1.CartEvent_builder{ItemRemoved: cartv1.ItemRemoved_builder{Sku: sku, Quantity: quantity}.Build()}.Build()
}

func TestAddingAnItem(t *testing.T) {
	t.Parallel()
	d := urdrtest.Decide(t, cart.Cart.AddItem, nil, addItem("42", "apple", 2)).
		Then(added("apple", 2))
	if d.State.Lines["apple"] != 2 {
		t.Errorf("lines = %v", d.State.Lines)
	}
	urdrtest.Decide(t, cart.Cart.AddItem, nil, addItem("42", "apple", 0)).
		ThenRejected(connect.CodeInvalidArgument)
}

func TestRemovingAnItemRemovesAllOfIt(t *testing.T) {
	t.Parallel()
	remove := cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple"}.Build()
	urdrtest.Decide(t, cart.Cart.RemoveItem, urdr.Events(added("apple", 2), added("apple", 1)), remove).
		Then(removed("apple", 3))
	urdrtest.Decide(t, cart.Cart.RemoveItem, nil, remove).
		ThenRejected(connect.CodeFailedPrecondition)
}
