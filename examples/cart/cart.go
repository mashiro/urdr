// Package cart demonstrates stream queries and an application-owned SKU index.
package cart

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
)

// Cart is a cart's state.
type Cart struct {
	Lines map[string]int32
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
	}
	return c
}

// Create creates the cart. The proto marks the request's cart_id new, which
// refuses a cart that exists.
func (c Cart) Create(_ context.Context, _ *cartv1.CreateCartRequest) ([]*cartv1.CartEvent, error) {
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

// summarizeCart omits empty carts.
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

// skuIndex is local to this single-process example. Replay restores it on
// startup. A multi-process deployment needs a shared durable destination.
type skuIndex struct {
	mu     sync.RWMutex
	seen   map[string]bool
	counts map[string]int64
}

func (idx *skuIndex) apply(_ context.Context, batch []urdr.Delivery[*cartv1.CartEvent]) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, e := range batch {
		if idx.seen[e.Position] {
			continue
		}
		idx.seen[e.Position] = true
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
			continue
		}
		idx.counts[sku] += delta
	}
	return nil
}

// Server implements the CartService.
type Server struct {
	// The command and query RPCs, from protoc-gen-urdr.
	cartv1.CartServiceCommands
	cartv1.CartServiceQueries
	carts *urdr.Stream[Cart, *cartv1.CartEvent]
}

var _ cartv1connect.CartServiceHandler = (*Server)(nil)

// New registers the application and describes its servers.
func New(s urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
	app := urdr.New(s, opts...)
	carts := cartv1.NewCartStream[Cart](app)
	index := &skuIndex{seen: map[string]bool{}, counts: map[string]int64{}}
	totals := urdr.NewView(app, "sku_index")
	urdr.ObserveBatch(totals, carts, index.apply)

	notifications := urdr.NewAction(app, "notifications")
	urdr.On(notifications, carts, (*cartv1.CartEvent).GetItemAdded, "item-added-notice",
		func(ctx context.Context, a urdr.ActionContext, e *cartv1.ItemAdded) error {
			// A real destination must deduplicate this key. The log may repeat.
			slog.InfoContext(ctx, "item added", "cart", a.ID, "sku", e.GetSku(), "key", a.Effect("notice"))
			return nil
		})
	// Everyone may change every cart here. Put your own check in its place.
	create := cartv1.NewCartServiceCreateCartCommand(carts, Cart.Create, urdr.WithAuthorization(urdr.AllowEveryone[*cartv1.CreateCartRequest]))
	addItem := cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem, urdr.WithAuthorization(urdr.AllowEveryone[*cartv1.AddItemRequest]))
	removeItem := cartv1.NewCartServiceRemoveItemCommand(carts, Cart.RemoveItem, urdr.WithAuthorization(urdr.AllowEveryone[*cartv1.RemoveItemRequest]))
	server := &Server{
		CartServiceCommands: cartv1.BindCartServiceCommands(create, addItem, removeItem),
		CartServiceQueries: cartv1.BindCartServiceQueries(
			cartv1.NewCartServiceGetCartQuery(carts, Cart.Get),
			cartv1.NewCartServiceGetSkuTotalsQuery(totals, index.get),
		),
		carts: carts,
	}
	return app, urdr.Server{
		Services: []urdr.ServeOption{
			cartv1connect.ServeCartService(server),
			// What a client can send again after it lost the response.
			urdr.ServeCommands(
				cartv1.ServeCartServiceCreateCart(create, server.CreateCart),
				cartv1.ServeCartServiceAddItem(addItem, server.AddItem),
				cartv1.ServeCartServiceRemoveItem(removeItem, server.RemoveItem),
			),
			urdr.ServeEvents(carts),
		},
		Admin:        []urdr.AdminOption{urdr.AdminStreams(carts), urdr.ServeReflection(), admin.Console("/")},
		AfterMigrate: func(ctx context.Context) error { return carts.ReplayBatch(ctx, index.apply) },
	}
}

// GetTotals reads current state, which includes every committed write, even
// when workers are down.
func (s *Server) GetTotals(ctx context.Context, req *cartv1.GetTotalsRequest) (*cartv1.GetTotalsResponse, error) {
	state, _, err := s.carts.StateAt(ctx, req.GetCartId(), 0)
	if err != nil {
		return nil, err
	}
	return cartv1.GetTotalsResponse_builder{Items: summarizeCart(req.GetCartId(), state).GetItems()}.Build(), nil
}

func (idx *skuIndex) get(_ context.Context, req *cartv1.GetSkuTotalsRequest) (*cartv1.GetSkuTotalsResponse, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return cartv1.GetSkuTotalsResponse_builder{Items: idx.counts[req.GetSku()]}.Build(), nil
}

// ListCarts folds the small example history on demand to include recent writes.
func (s *Server) ListCarts(ctx context.Context, req *cartv1.ListCartsRequest) (*cartv1.ListCartsResponse, error) {
	page, err := urdr.Paginate(ctx, req.GetPageToken(), req.GetPageSize(), func(ctx context.Context, after *string, limit int) ([]*cartv1.CartSummary, error) {
		states := map[string]Cart{}
		err := s.carts.Replay(ctx, func(_ context.Context, d urdr.Delivery[*cartv1.CartEvent]) error {
			if after == nil || d.ID > *after {
				states[d.ID] = states[d.ID].Apply(d.Event)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		var rows []*cartv1.CartSummary
		for _, id := range slices.Sorted(maps.Keys(states)) {
			if row := summarizeCart(id, states[id]); row != nil {
				rows = append(rows, row)
			}
			if len(rows) == limit {
				break
			}
		}
		return rows, nil
	}, (*cartv1.CartSummary).GetCartId)
	if err != nil {
		return nil, err
	}
	return cartv1.ListCartsResponse_builder{Carts: page.Items, NextPageToken: page.Next}.Build(), nil
}

// GetCarts returns summaries for the requested nonempty carts.
func (s *Server) GetCarts(ctx context.Context, req *cartv1.GetCartsRequest) (*cartv1.GetCartsResponse, error) {
	rows := map[string]*cartv1.CartSummary{}
	for _, id := range req.GetCartIds() {
		state, _, err := s.carts.StateAt(ctx, id, 0)
		if err != nil {
			return nil, err
		}
		if row := summarizeCart(id, state); row != nil {
			rows[id] = row
		}
	}
	return cartv1.GetCartsResponse_builder{Carts: rows}.Build(), nil
}
