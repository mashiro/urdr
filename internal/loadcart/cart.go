// Package loadcart defines the cart used by the load server and storage experiments.
package loadcart

import (
	"context"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

// State holds SKU quantities and the total item count.
type State struct {
	Lines map[string]int32
	Items int32
}

// Apply updates the cart from one committed event.
func (c State) Apply(e *loadv1.CartEvent) State {
	switch e.WhichEvent() {
	case loadv1.CartEvent_Created_case:
		c.Lines = make(map[string]int32)
	case loadv1.CartEvent_ItemAdded_case:
		if c.Lines == nil {
			c.Lines = make(map[string]int32)
		}
		item := e.GetItemAdded()
		c.Lines[item.GetSku()] += item.GetQuantity()
		c.Items += item.GetQuantity()
	}
	return c
}

// Create rejects an existing cart.
func (c State) Create(context.Context, *loadv1.CreateCartRequest) ([]*loadv1.CartEvent, error) {
	if c.Lines != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "cart exists")
	}
	return urdr.Events(loadv1.Created_builder{}.CartEvent()), nil
}

// Add records one change to the requested SKU.
func (State) Add(_ context.Context, req *loadv1.AddItemRequest) ([]*loadv1.CartEvent, error) {
	return urdr.Events(loadv1.ItemAdded_builder{Sku: req.GetSku(), Quantity: req.GetQuantity()}.CartEvent()), nil
}

// Get returns the current lines.
func (c State) Get(context.Context, *loadv1.GetCartRequest) (*loadv1.GetCartResponse, error) {
	return loadv1.GetCartResponse_builder{Lines: c.Lines}.Build(), nil
}
