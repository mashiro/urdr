// Package cart demonstrates stream queries and an application-owned SKU index.
package cart

import (
	"context"
	"maps"
	"slices"
	"sync"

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
	mu       sync.RWMutex
	versions map[string]uint64
	counts   map[string]int64
}

func (idx *skuIndex) apply(_ context.Context, batch []urdr.Delivery[*cartv1.CartEvent]) error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, e := range batch {
		if e.Version <= idx.versions[e.ID] {
			continue
		}
		idx.versions[e.ID] = e.Version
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
	source string
	carts  *urdr.Stream[Cart, *cartv1.CartEvent]
}

var _ cartv1connect.CartServiceHandler = (*Server)(nil)

// New wires the application on the store, with the App's options (main's
// extensions, say), and restores the in-memory index. It returns the App and what it
// serves: the CartService, the cart events for other services to follow,
// and AdminService with gRPC reflection and the web console on
// 127.0.0.1:9090; app.Serve or app.Handler serves them (Handler leaves out
// the admin server), checking each request against its proto's rules.
func New(ctx context.Context, s store.Store, opts ...urdr.Option) (*urdr.App, []urdr.ServeOption, error) {
	app := urdr.New(s, opts...)
	carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
	index := &skuIndex{versions: map[string]uint64{}, counts: map[string]int64{}}
	totals := urdr.NewReactor(app, "sku_index")
	urdr.ObserveBatch(totals, carts, index.apply)
	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	if err := carts.ReplayBatch(ctx, index.apply); err != nil {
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
			cartv1.NewCartServiceGetSkuTotalsQuery(totals, index.get),
		),
		carts: carts,
	}
	return app, []urdr.ServeOption{
		cartv1connect.ServeCartService(server),
		urdr.ServeEvents(carts),
		urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), urdr.ServeReflection(), admin.Console("/")),
	}, nil
}

// GetTotals reads current state even when workers are down.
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
