// Package cart is urdr's example application: a shopping cart whose lines
// are projected inline and whose item totals are projected in the
// background.
package cart

import (
	"context"
	"database/sql"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/examples/cart/gen/cart/v1/cartv1connect"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/postgres"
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
	}
	return c
}

func (c Cart) AddItem(_ context.Context, cmd *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
	if cmd.GetQuantity() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("quantity must be positive"))
	}
	return urdr.Events(cartv1.CartEvent_builder{
		ItemAdded: cartv1.ItemAdded_builder{Sku: cmd.GetSku(), Quantity: cmd.GetQuantity()}.Build(),
	}.Build()), nil
}

func (c Cart) RemoveItem(_ context.Context, cmd *cartv1.RemoveItemRequest) ([]*cartv1.CartEvent, error) {
	quantity, ok := c.Lines[cmd.GetSku()]
	if !ok {
		return nil, errors.New("item not in cart")
	}
	return urdr.Events(cartv1.CartEvent_builder{
		ItemRemoved: cartv1.ItemRemoved_builder{Sku: cmd.GetSku(), Quantity: quantity}.Build(),
	}.Build()), nil
}

// The read-model tables, which the application creates itself.
const schema = `
CREATE TABLE IF NOT EXISTS cart_lines (
    cart_id text NOT NULL,
    sku text NOT NULL,
    quantity integer NOT NULL,
    PRIMARY KEY (cart_id, sku)
);
CREATE TABLE IF NOT EXISTS cart_totals (
    cart_id text PRIMARY KEY,
    items integer NOT NULL
);`

func projectLines(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*cartv1.CartEvent]) error {
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		ev := e.Event.GetItemAdded()
		_, err := tx.ExecContext(ctx, `
			INSERT INTO cart_lines (cart_id, sku, quantity) VALUES ($1, $2, $3)
			ON CONFLICT (cart_id, sku) DO UPDATE SET quantity = cart_lines.quantity + $3`,
			e.ID, ev.GetSku(), ev.GetQuantity())
		return err
	case cartv1.CartEvent_ItemRemoved_case:
		_, err := tx.ExecContext(ctx, `DELETE FROM cart_lines WHERE cart_id = $1 AND sku = $2`,
			e.ID, e.Event.GetItemRemoved().GetSku())
		return err
	}
	return nil
}

// projectTotals counts a cart's items.
func projectTotals(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*cartv1.CartEvent]) error {
	var change int32
	switch e.Event.WhichEvent() {
	case cartv1.CartEvent_ItemAdded_case:
		change = e.Event.GetItemAdded().GetQuantity()
	case cartv1.CartEvent_ItemRemoved_case:
		change = -e.Event.GetItemRemoved().GetQuantity()
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO cart_totals (cart_id, items) VALUES ($1, $2)
		ON CONFLICT (cart_id) DO UPDATE SET items = cart_totals.items + $2`,
		e.ID, change)
	return err
}

// Server implements the CartService.
type Server struct {
	addItem    urdr.Handler[cartv1.AddItemRequest, cartv1.AddItemResponse]
	removeItem urdr.Handler[cartv1.RemoveItemRequest, cartv1.RemoveItemResponse]
	totals     *urdr.Background
	db         *sql.DB
}

var _ cartv1connect.CartServiceHandler = (*Server)(nil)

// New wires the application on the pool and creates its tables. It returns
// the App, for the caller to run, and an HTTP handler serving the
// CartService and the cart events for other services to follow, with the
// handler options (interceptors, for instance).
func New(ctx context.Context, pool *pgxpool.Pool, opts ...connect.HandlerOption) (*urdr.App, http.Handler, error) {
	store := postgres.New(pool)
	db := store.DB()
	app := urdr.New(store)
	carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
	urdr.On(urdr.NewInline(app, "cart_lines"), carts, projectLines)
	totals := urdr.NewBackground(app, "cart_totals")
	urdr.On(totals, carts, projectTotals)

	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return nil, nil, err
	}
	server := &Server{
		addItem: urdr.Respond(
			urdr.NewCommand(carts, (*cartv1.AddItemRequest).GetCartId, Cart.AddItem,
				urdr.CommandID((*cartv1.AddItemRequest).GetCommandId)),
			func(r urdr.Result[Cart]) *cartv1.AddItemResponse {
				return cartv1.AddItemResponse_builder{Version: r.Version, Position: r.Position}.Build()
			}),
		removeItem: urdr.Respond(
			urdr.NewCommand(carts, (*cartv1.RemoveItemRequest).GetCartId, Cart.RemoveItem,
				urdr.CommandID((*cartv1.RemoveItemRequest).GetCommandId)),
			func(r urdr.Result[Cart]) *cartv1.RemoveItemResponse {
				return cartv1.RemoveItemResponse_builder{Version: r.Version, Position: r.Position}.Build()
			}),
		totals: totals,
		db:     db,
	}
	mux := http.NewServeMux()
	mux.Handle(cartv1connect.NewCartServiceHandler(server, opts...))
	mux.Handle(urdrv1connect.NewEventServiceHandler(urdr.NewEventService(app, carts), opts...))
	return app, mux, nil
}

func (s *Server) AddItem(ctx context.Context, req *connect.Request[cartv1.AddItemRequest]) (*connect.Response[cartv1.AddItemResponse], error) {
	return s.addItem(ctx, req)
}

func (s *Server) RemoveItem(ctx context.Context, req *connect.Request[cartv1.RemoveItemRequest]) (*connect.Response[cartv1.RemoveItemResponse], error) {
	return s.removeItem(ctx, req)
}

func (s *Server) GetCart(ctx context.Context, req *connect.Request[cartv1.GetCartRequest]) (*connect.Response[cartv1.GetCartResponse], error) {
	rows, err := s.db.QueryContext(ctx, `SELECT sku, quantity FROM cart_lines WHERE cart_id = $1`, req.Msg.GetCartId())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	lines := map[string]int32{}
	for rows.Next() {
		var sku string
		var quantity int32
		if err := rows.Scan(&sku, &quantity); err != nil {
			return nil, err
		}
		lines[sku] = quantity
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return connect.NewResponse(cartv1.GetCartResponse_builder{Lines: lines}.Build()), nil
}

func (s *Server) GetTotals(ctx context.Context, req *connect.Request[cartv1.GetTotalsRequest]) (*connect.Response[cartv1.GetTotalsResponse], error) {
	if err := s.totals.Await(ctx, req.Msg.GetAfter()); err != nil {
		return nil, err
	}
	var items int32
	err := s.db.QueryRowContext(ctx, `SELECT items FROM cart_totals WHERE cart_id = $1`, req.Msg.GetCartId()).Scan(&items)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	return connect.NewResponse(cartv1.GetTotalsResponse_builder{Items: items}.Build()), nil
}
