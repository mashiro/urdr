package main

import (
	"context"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/store"
)

type cart struct {
	lines map[string]int32
	items int32
}

func (c cart) Apply(e *loadv1.CartEvent) cart {
	switch e.WhichEvent() {
	case loadv1.CartEvent_Created_case:
		c.lines = make(map[string]int32)
	case loadv1.CartEvent_ItemAdded_case:
		if c.lines == nil {
			c.lines = make(map[string]int32)
		}
		item := e.GetItemAdded()
		c.lines[item.GetSku()] += item.GetQuantity()
		c.items += item.GetQuantity()
	}
	return c
}

func (c cart) create(context.Context, *loadv1.CreateCartRequest) ([]*loadv1.CartEvent, error) {
	if c.lines != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "cart exists")
	}
	return urdr.Events(loadv1.Created_builder{}.CartEvent()), nil
}

func (cart) add(_ context.Context, req *loadv1.AddItemRequest) ([]*loadv1.CartEvent, error) {
	return urdr.Events(loadv1.ItemAdded_builder{Sku: req.GetSku(), Quantity: req.GetQuantity()}.CartEvent()), nil
}

func (c cart) get(context.Context, *loadv1.GetCartRequest) (*loadv1.GetCartResponse, error) {
	return loadv1.GetCartResponse_builder{Lines: c.lines}.Build(), nil
}

func summary(_ string, c cart) *loadv1.GetTotalsResponse {
	if c.items == 0 {
		return nil
	}
	return loadv1.GetTotalsResponse_builder{Items: c.items}.Build()
}

type server struct {
	loadv1.LoadServiceCommands
	loadv1.LoadServiceQueries
	summaries *urdr.StreamView[cart, *loadv1.CartEvent, *loadv1.GetTotalsResponse]
	totals    *urdr.View[*loadv1.GetSkuTotalsResponse]
}

func newServer(ctx context.Context, s store.Store, opts ...urdr.Option) (*urdr.App, urdr.HandlerOption, error) {
	app := urdr.New(s, opts...)
	carts := urdr.NewStream[cart, *loadv1.CartEvent](app, "cart")
	srv := &server{
		summaries: urdr.NewStreamView(app, carts, "cart_summaries", summary),
		totals:    urdr.NewView[*loadv1.GetSkuTotalsResponse](app, "sku_totals", urdr.BackgroundMode[*loadv1.GetSkuTotalsResponse]()),
	}
	urdr.ProjectEvent(srv.totals, carts, (*loadv1.CartEvent).GetItemAdded, projectItem)
	srv.LoadServiceCommands = loadv1.BindLoadServiceCommands(
		loadv1.NewLoadServiceCreateCartCommand(carts, cart.create),
		loadv1.NewLoadServiceAddItemCommand(carts, cart.add),
	)
	srv.LoadServiceQueries = loadv1.BindLoadServiceQueries(
		loadv1.NewLoadServiceGetCartQuery(carts, cart.get),
		loadv1.NewLoadServiceGetSkuTotalsQuery(srv.totals, srv.getSkuTotals),
	)
	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	return app, loadv1connect.ServeLoadService(srv), nil
}

func projectItem(_ context.Context, w *urdr.ViewTx[*loadv1.GetSkuTotalsResponse], _ urdr.Envelope[*loadv1.CartEvent], item *loadv1.ItemAdded) error {
	w.Update(item.GetSku(), func(v *loadv1.GetSkuTotalsResponse) *loadv1.GetSkuTotalsResponse {
		v.SetItems(v.GetItems() + int64(item.GetQuantity()))
		return v
	})
	return nil
}

func (s *server) GetTotals(ctx context.Context, req *loadv1.GetTotalsRequest) (*loadv1.GetTotalsResponse, error) {
	v, ok, err := s.summaries.Get(ctx, req.GetCartId())
	if !ok && err == nil {
		return &loadv1.GetTotalsResponse{}, nil
	}
	return v, err
}

func (s *server) getSkuTotals(ctx context.Context, req *loadv1.GetSkuTotalsRequest) (*loadv1.GetSkuTotalsResponse, error) {
	v, ok, err := s.totals.Get(ctx, req.GetSku())
	if !ok && err == nil {
		return &loadv1.GetSkuTotalsResponse{}, nil
	}
	return v, err
}
