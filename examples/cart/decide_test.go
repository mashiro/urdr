package cart_test

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// The handlers, given events and a command, without a database.

func added(sku string, quantity int32) *cartv1.CartEvent {
	return cartv1.ItemAdded_builder{Sku: sku, Quantity: quantity}.CartEvent()
}

func removed(sku string, quantity int32) *cartv1.CartEvent {
	return cartv1.ItemRemoved_builder{Sku: sku, Quantity: quantity}.CartEvent()
}

func TestAddingAnItem(t *testing.T) {
	t.Parallel()
	d := urdrtest.Decide(t, cart.Cart.AddItem, nil, addItem("42", "apple", 2)).
		Then(added("apple", 2))
	if d.State.Lines["apple"] != 2 {
		t.Errorf("lines = %v", d.State.Lines)
	}
}

func TestRemovingAnItemRemovesAllOfIt(t *testing.T) {
	t.Parallel()
	remove := cartv1.RemoveItemRequest_builder{CartId: "42", Sku: "apple"}.Build()
	urdrtest.Decide(t, cart.Cart.RemoveItem, urdr.Events(added("apple", 2), added("apple", 1)), remove).
		Then(removed("apple", 3))
	urdrtest.Decide(t, cart.Cart.RemoveItem, nil, remove).
		ThenRejected(connect.CodeFailedPrecondition)
}

func TestWrappingANilEventPanics(t *testing.T) {
	defer func() {
		if v := recover(); v == nil || !strings.Contains(fmt.Sprint(v), "no event to wrap") {
			t.Errorf("panic = %v, want one saying there is no event to wrap", v)
		}
	}()
	var none *cartv1.ItemAdded
	none.CartEvent()
}
