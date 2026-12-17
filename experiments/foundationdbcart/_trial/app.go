package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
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

type server struct {
	loadv1.LoadServiceCommands
	loadv1.LoadServiceQueries
	carts               *urdr.Stream[cart, *loadv1.CartEvent]
	reports             *pgxpool.Pool
	exposeStorageErrors bool
}

func bindServer(ctx context.Context, app *urdr.App, reports *pgxpool.Pool) (*urdr.App, urdr.HandlerOption, error) {
	carts := urdr.NewStream[cart, *loadv1.CartEvent](app, "cart")
	srv := &server{carts: carts, reports: reports}
	totals := urdr.NewReactor(app, "sku_index", urdr.WithWorkers(32))
	urdr.ObserveBatch(totals, carts, srv.apply)
	srv.LoadServiceCommands = loadv1.BindLoadServiceCommands(
		loadv1.NewLoadServiceCreateCartCommand(carts, cart.create),
		loadv1.NewLoadServiceAddItemCommand(carts, cart.add),
	)
	srv.LoadServiceQueries = loadv1.BindLoadServiceQueries(
		loadv1.NewLoadServiceGetCartQuery(carts, cart.get),
		loadv1.NewLoadServiceGetSkuTotalsQuery(totals, srv.getSkuTotals),
	)
	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	return app, loadv1connect.ServeLoadService(srv), nil
}

func (s *server) GetTotals(ctx context.Context, req *loadv1.GetTotalsRequest) (*loadv1.GetTotalsResponse, error) {
	c, _, err := s.carts.StateAt(ctx, req.GetCartId(), 0)
	if err != nil {
		return nil, err
	}
	return loadv1.GetTotalsResponse_builder{Items: c.items}.Build(), nil
}

func (s *server) getSkuTotals(ctx context.Context, req *loadv1.GetSkuTotalsRequest) (*loadv1.GetSkuTotalsResponse, error) {
	var items int64
	err := s.reports.QueryRow(ctx, "SELECT COALESCE((SELECT items FROM totals WHERE sku=$1),0)", req.GetSku()).Scan(&items)
	if err != nil {
		return nil, err
	}
	return loadv1.GetSkuTotalsResponse_builder{Items: items}.Build(), nil
}

// CreateCart assigns the stable routing key required for a remote command with an ID.
func (s *server) CreateCart(ctx context.Context, r *loadv1.CreateCartRequest) (*loadv1.CreateCartResponse, error) {
	if r.GetCartId() == "" && r.GetCommandId() != "" {
		h := sha256.Sum256([]byte(r.GetCommandId()))
		r.SetCartId(hex.EncodeToString(h[:16]))
	}
	return s.LoadServiceCommands.CreateCart(ctx, r)
}

// AddItem exposes invalid commands and optionally two storage codes.
// Leave remote errors to Connect's context handling once the request ends.
func (s *server) AddItem(ctx context.Context, r *loadv1.AddItemRequest) (*loadv1.AddItemResponse, error) {
	out, err := s.LoadServiceCommands.AddItem(ctx, r)
	if err != nil && connect.CodeOf(err) == connect.CodeInvalidArgument {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid item command").WithCause(err)
	}
	var remote *connect.Error
	if s.exposeStorageErrors && ctx.Err() == nil && errors.As(err, &remote) && remote.IsRemote() {
		switch remote.Code() {
		case connect.CodeAborted:
			return nil, connect.NewError(connect.CodeAborted, "cart version conflict")
		case connect.CodeUnavailable:
			return nil, connect.NewError(connect.CodeUnavailable, "cart storage unavailable")
		}
	}
	return out, err
}
