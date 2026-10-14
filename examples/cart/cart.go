// Package cart is urdr's example application: a shopping cart whose lines
// are projected inline and whose item totals are projected in the
// background.
package cart

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"slices"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/validate"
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
	// The command RPCs, from protoc-gen-urdr.
	cartv1.CartServiceCommands
	totals *urdr.Background
	db     *sql.DB
}

var _ cartv1connect.CartServiceHandler = (*Server)(nil)

// New wires the application on the pool and creates its tables. It returns
// the App, for the caller to run, and an HTTP handler serving the
// CartService and the cart events for other services to follow, through the
// interceptors, after checking each request against its proto's rules.
func New(ctx context.Context, pool *pgxpool.Pool, interceptors ...connect.ServerInterceptor) (*urdr.App, http.Handler, error) {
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
		CartServiceCommands: cartv1.CartServiceCommands{
			AddItemHandler:    cartv1.RespondAddItem(cartv1.NewAddItemCommand(carts, Cart.AddItem)),
			RemoveItemHandler: cartv1.RespondRemoveItem(cartv1.NewRemoveItemCommand(carts, Cart.RemoveItem)),
		},
		totals: totals,
		db:     db,
	}
	// protovalidate checks the requests' fields against the rules in the
	// proto, inside the caller's interceptors (so a rejected request is
	// still traced) and before the handlers run.
	srv := connect.NewServer(append(slices.Clip(interceptors), validate.NewServerInterceptor())...)
	cartv1connect.RegisterCartServiceHandler(srv, server)
	urdrv1connect.RegisterEventServiceHandler(srv, urdr.NewEventService(app, carts))
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	return app, mux, nil
}

func (s *Server) GetCart(ctx context.Context, req *cartv1.GetCartRequest) (*cartv1.GetCartResponse, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT sku, quantity FROM cart_lines WHERE cart_id = $1`, req.GetCartId())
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
	return cartv1.GetCartResponse_builder{Lines: lines}.Build(), nil
}

func (s *Server) GetTotals(ctx context.Context, req *cartv1.GetTotalsRequest) (*cartv1.GetTotalsResponse, error) {
	if err := s.totals.Await(ctx, req.GetAfter()); err != nil {
		return nil, err
	}
	var items int32
	err := s.db.QueryRowContext(ctx, `SELECT items FROM cart_totals WHERE cart_id = $1`, req.GetCartId()).Scan(&items)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	return cartv1.GetTotalsResponse_builder{Items: items}.Build(), nil
}
