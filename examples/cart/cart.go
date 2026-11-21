// Package cart is urdr's example application: a shopping cart read from
// its state, whose lines are projected inline and whose item totals are
// projected in the background.
package cart

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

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

// The projections' tables, which app.Migrate creates.
const (
	linesSchema = `
CREATE TABLE cart_lines (
    cart_id text NOT NULL,
    sku text NOT NULL,
    quantity integer NOT NULL,
    PRIMARY KEY (cart_id, sku)
)`
	totalsSchema = `
CREATE TABLE cart_totals (
    cart_id text PRIMARY KEY,
    items integer NOT NULL
)`
)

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
	case cartv1.CartEvent_Created_case:
	}
	return nil
}

// projectTotals counts carts' items, from 0 when a cart is created. It
// takes the events several at a time and writes them with one statement,
// so that it keeps up with many carts changing at once.
func projectTotals(ctx context.Context, tx *sql.Tx, es []urdr.Envelope[*cartv1.CartEvent]) error {
	// One row per cart: one statement cannot change a row twice.
	var carts []string
	changes := map[string]int32{}
	for _, e := range es {
		var change int32
		switch e.Event.WhichEvent() {
		case cartv1.CartEvent_ItemAdded_case:
			change = e.Event.GetItemAdded().GetQuantity()
		case cartv1.CartEvent_ItemRemoved_case:
			change = -e.Event.GetItemRemoved().GetQuantity()
		case cartv1.CartEvent_Created_case:
		}
		if _, ok := changes[e.ID]; !ok {
			carts = append(carts, e.ID)
		}
		changes[e.ID] += change
	}
	var values strings.Builder
	args := make([]any, 0, 2*len(carts))
	for i, id := range carts {
		if i > 0 {
			values.WriteString(", ")
		}
		fmt.Fprintf(&values, "($%d, $%d)", 2*i+1, 2*i+2)
		args = append(args, id, changes[id])
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO cart_totals (cart_id, items) VALUES `+values.String()+`
		ON CONFLICT (cart_id) DO UPDATE SET items = cart_totals.items + excluded.items`,
		args...)
	return err
}

// Server implements the CartService.
type Server struct {
	// The command and query RPCs, from protoc-gen-urdr.
	cartv1.CartServiceCommands
	cartv1.CartServiceQueries
	db *sql.DB
}

var _ cartv1connect.CartServiceHandler = (*Server)(nil)

// New wires the application on the store (PostgreSQL or SQLite), with the
// App's options (main's extensions, say), and creates its tables. It
// returns the App and what it serves: the CartService, the cart events for
// other services to follow, and AdminService with gRPC reflection and the
// web console on 127.0.0.1:9090; app.Serve or app.Handler serves them
// (Handler leaves out the admin server), checking each request against its
// proto's rules.
func New(ctx context.Context, s store.Store, opts ...urdr.Option) (*urdr.App, []urdr.ServeOption, error) {
	app := urdr.New(s, opts...)
	carts := urdr.NewStream[Cart, *cartv1.CartEvent](app, "cart")
	urdr.On(urdr.NewInline(app, "cart_lines", urdr.WithSchema(linesSchema, "cart_lines")), carts, projectLines)
	totals := urdr.NewBackground(app, "cart_totals", urdr.WithSchema(totalsSchema, "cart_totals"))
	urdr.OnBatch(totals, carts, projectTotals)

	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	db := app.DB()
	server := &Server{
		CartServiceCommands: cartv1.BindCartServiceCommands(
			cartv1.NewCartServiceCreateCartCommand(carts, Cart.Create),
			cartv1.NewCartServiceAddItemCommand(carts, Cart.AddItem),
			cartv1.NewCartServiceRemoveItemCommand(carts, Cart.RemoveItem),
		),
		CartServiceQueries: cartv1.BindCartServiceQueries(
			cartv1.NewCartServiceGetCartQuery(carts, Cart.Get),
			cartv1.NewCartServiceGetTotalsQuery(totals, getTotals(db)),
		),
		db: db,
	}
	return app, []urdr.ServeOption{
		cartv1connect.ServeCartService(server),
		urdr.ServeEvents(carts),
		urdr.AdminServer("127.0.0.1:9090", urdr.AdminStreams(carts), urdr.ServeReflection(), admin.Console("/")),
	}, nil
}

// getTotals reads a cart's totals; GetTotals runs it once the projection
// has applied the event the request names.
func getTotals(db *sql.DB) urdr.Handler[*cartv1.GetTotalsRequest, *cartv1.GetTotalsResponse] {
	return func(ctx context.Context, req *cartv1.GetTotalsRequest) (*cartv1.GetTotalsResponse, error) {
		var items int32
		err := db.QueryRowContext(ctx, `SELECT items FROM cart_totals WHERE cart_id = $1`, req.GetCartId()).Scan(&items)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return cartv1.GetTotalsResponse_builder{Items: items}.Build(), nil
	}
}

func (s *Server) ListCarts(ctx context.Context, req *cartv1.ListCartsRequest) (*cartv1.ListCartsResponse, error) {
	page, err := urdr.Paginate(ctx, req.GetPageToken(), req.GetPageSize(),
		func(ctx context.Context, after *string, limit int) ([]*cartv1.CartSummary, error) {
			var from string
			if after != nil {
				from = *after
			}
			rows, err := s.db.QueryContext(ctx, `
				SELECT cart_id, count(*), sum(quantity) FROM cart_lines WHERE cart_id > $1
				GROUP BY cart_id ORDER BY cart_id LIMIT $2`, from, limit)
			if err != nil {
				return nil, err
			}
			defer func() { _ = rows.Close() }()
			var carts []*cartv1.CartSummary
			for rows.Next() {
				var id string
				var lines, items int32
				if err := rows.Scan(&id, &lines, &items); err != nil {
					return nil, err
				}
				carts = append(carts, cartv1.CartSummary_builder{CartId: id, Lines: lines, Items: items}.Build())
			}
			return carts, rows.Err()
		},
		(*cartv1.CartSummary).GetCartId)
	if err != nil {
		return nil, err
	}
	return cartv1.ListCartsResponse_builder{Carts: page.Items, NextPageToken: page.Next}.Build(), nil
}
