// Package cart is urdr's example application: a shopping cart read from
// its state, with an inline StreamView of cart summaries and a background
// View of units per SKU across carts.
package cart

import (
	"context"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/store"
)

// Cart is a cart's state.
type Cart struct {
	Created bool
	Lines   map[string]int32
}

func (c Cart) Apply(e *cartv1.CartEvent) Cart {
	if c.Lines == nil {
		c.Lines = map[string]int32{}
	}
	switch e.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		ev := e.GetItemAdded()
		c.Lines[ev.GetSku()] += ev.GetQuantity()
	case cartv1.CartEvent_ItemRemoved_case:
		delete(c.Lines, e.GetItemRemoved().GetSku())
	case cartv1.CartEvent_Created_case:
		c.Created = true
	}
	return c
}

// Create creates the cart; creating one again is refused.
func (c Cart) Create(_ context.Context, _ *cartv1.CreateCartRequest) ([]*cartv1.CartEvent, error) {
	if c.Created {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the cart exists")
	}
	return urdr.Events(cartv1.Created_builder{}.CartEvent()), nil
}

func (c Cart) AddItem(_ context.Context, cmd *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
	return urdr.Events(cartv1.ItemAdded_builder{Sku: cmd.GetSku(), Quantity: cmd.GetQuantity()}.CartEvent()), nil
}

// Get answers GetCart from the cart's state.
func (c Cart) Get(_ context.Context, _ *cartv1.GetCartRequest) (*cartv1.GetCartResponse, error) {
	return cartv1.GetCartResponse_builder{Lines: c.Lines}.Build(), nil
}

func (c Cart) RemoveItem(_ context.Context, cmd *cartv1.RemoveItemRequest) ([]*cartv1.CartEvent, error) {
	quantity, ok := c.Lines[cmd.GetSku()]
	if !ok {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "item not in cart")
	}
	return urdr.Events(cartv1.ItemRemoved_builder{Sku: cmd.GetSku(), Quantity: quantity}.CartEvent()), nil
}

// summarizeCart derives a cart's inline StreamView row from its state.
// Returning nil deletes the row when the cart holds no items.
func summarizeCart(id string, c Cart) *cartv1.CartSummary {
	if len(c.Lines) == 0 {
		return nil
	}
	var items int32
	for _, q := range c.Lines {
		items += q
	}
	return cartv1.CartSummary_builder{
		CartId: id,
		Lines:  int32(len(c.Lines)),
		Items:  items,
	}.Build()
}

// projectSkuTotals counts units of each SKU across all carts.
func projectSkuTotals(_ context.Context, w *urdr.ViewTx[*cartv1.GetSkuTotalsResponse], e urdr.Envelope[*cartv1.CartEvent]) error {
	var sku string
	var delta int64
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		added := e.Event.GetItemAdded()
		sku, delta = added.GetSku(), int64(added.GetQuantity())
	case cartv1.CartEvent_ItemRemoved_case:
		removed := e.Event.GetItemRemoved()
		sku, delta = removed.GetSku(), -int64(removed.GetQuantity())
	case cartv1.CartEvent_Created_case:
		return nil
	}
	w.Update(sku, func(cur *cartv1.GetSkuTotalsResponse) *cartv1.GetSkuTotalsResponse {
		cur.SetItems(cur.GetItems() + delta)
		return cur
	})
	return nil
}

// Server implements the CartService.
type Server struct {
	// The command and query RPCs, from protoc-gen-urdr.
	cartv1.CartServiceCommands
	cartv1.CartServiceQueries
	source    string
	summaries *urdr.StreamView[Cart, *cartv1.CartEvent, *cartv1.CartSummary]
}

var _ cartv1connect.CartServiceHandler = (*Server)(nil)

// New wires the application on the store, with the App's options (main's
// extensions, say), and creates its tables. It returns the App and what it
// serves: the CartService, the cart events for other services to follow,
// and AdminService with gRPC reflection and the web console on
// 127.0.0.1:9090; app.Serve or app.Handler serves them (Handler leaves out
// the admin server), checking each request against its proto's rules.
func New(ctx context.Context, s store.Store, opts ...urdr.Option) (*urdr.App, []urdr.ServeOption, error) {
	app := urdr.New(s, opts...)
	carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
	summaries := urdr.NewStreamView(app, carts, "cart_summaries", summarizeCart)
	totals := urdr.NewView[*cartv1.GetSkuTotalsResponse](app, "sku_totals", urdr.BackgroundMode[*cartv1.GetSkuTotalsResponse]())
	urdr.Project(totals, carts, projectSkuTotals)

	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	source, err := s.Source(ctx)
	if err != nil {
		return nil, nil, err
	}
	server := &Server{
		source: source,
		CartServiceCommands: cartv1.BindCartServiceCommands(
			cartv1.NewCartServiceCreateCartCommand(carts, Cart.Create),
			cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem),
			cartv1.NewCartServiceRemoveItemCommand(carts, Cart.RemoveItem),
		),
		CartServiceQueries: cartv1.BindCartServiceQueries(
			cartv1.NewCartServiceGetCartQuery(carts, Cart.Get),
			cartv1.NewCartServiceGetSkuTotalsQuery(totals, getSkuTotals(totals)),
		),
		summaries: summaries,
	}
	return app, []urdr.ServeOption{
		cartv1connect.ServeCartService(server),
		urdr.ServeEvents(carts),
		urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), urdr.ServeReflection(), admin.Console("/")),
	}, nil
}

// GetTotals reads the summary committed with the cart. An empty cart has
// no summary row. A token only needs validation, even when workers are down.
func (s *Server) GetTotals(ctx context.Context, req *cartv1.GetTotalsRequest) (*cartv1.GetTotalsResponse, error) {
	if token := req.GetAfter(); token != "" {
		local, err := store.LocalPosition(s.source, token)
		if err == nil {
			_, err = store.ParseToken(local)
		}
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err.Error())
		}
	}
	summary, _, err := s.summaries.Get(ctx, req.GetCartId())
	if err != nil {
		return nil, err
	}
	return cartv1.GetTotalsResponse_builder{Items: summary.GetItems()}.Build(), nil
}

// getSkuTotals reads the aggregate after the generated query has waited
// for the requested token, if any.
func getSkuTotals(totals *urdr.View[*cartv1.GetSkuTotalsResponse]) urdr.Handler[*cartv1.GetSkuTotalsRequest, *cartv1.GetSkuTotalsResponse] {
	return func(ctx context.Context, req *cartv1.GetSkuTotalsRequest) (*cartv1.GetSkuTotalsResponse, error) {
		v, ok, err := totals.Get(ctx, req.GetSku())
		if err != nil {
			return nil, err
		}
		if !ok {
			return cartv1.GetSkuTotalsResponse_builder{}.Build(), nil
		}
		return v, nil
	}
}

func (s *Server) ListCarts(ctx context.Context, req *cartv1.ListCartsRequest) (*cartv1.ListCartsResponse, error) {
	page, err := s.summaries.List(ctx, urdr.PageToken(req.GetPageToken()), urdr.PageSize(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	return cartv1.ListCartsResponse_builder{Carts: page.Items, NextPageToken: page.Next}.Build(), nil
}

// GetCarts answers a keyed batch without one database query per cart.
func (s *Server) GetCarts(ctx context.Context, req *cartv1.GetCartsRequest) (*cartv1.GetCartsResponse, error) {
	carts, err := s.summaries.GetMany(ctx, req.GetCartIds())
	if err != nil {
		return nil, err
	}
	return cartv1.GetCartsResponse_builder{Carts: carts}.Build(), nil
}
