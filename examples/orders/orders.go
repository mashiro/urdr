// Package orders demonstrates a list in the application's own database, which
// a query reads only with evidence that it is up to date, and a receipt mail.
package orders

import (
	"context"
	_ "embed"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	shopv1 "github.com/mashiro/urdr/examples/orders/gen/shop/v1"
	"github.com/mashiro/urdr/examples/orders/gen/shop/v1/shopv1connect"
	pgreceipts "github.com/mashiro/urdr/receipts/postgres"
)

// Order is an order's state.
type Order struct {
	Email      string
	TotalCents int64
	Status     shopv1.OrderStatus
}

func (o Order) Apply(e *shopv1.OrderEvent) Order {
	switch e.WhichEvent() {
	case shopv1.OrderEvent_Placed_case:
		o.Email, o.TotalCents = e.GetPlaced().GetEmail(), e.GetPlaced().GetTotalCents()
		o.Status = shopv1.OrderStatus_ORDER_STATUS_OPEN
	case shopv1.OrderEvent_Confirmed_case:
		o.Status = shopv1.OrderStatus_ORDER_STATUS_CONFIRMED
	case shopv1.OrderEvent_Cancelled_case:
		o.Status = shopv1.OrderStatus_ORDER_STATUS_CANCELLED
	}
	return o
}

func (o Order) Place(_ context.Context, cmd *shopv1.PlaceOrderRequest) ([]*shopv1.OrderEvent, error) {
	return urdr.Events(shopv1.Placed_builder{Email: cmd.GetEmail(), TotalCents: cmd.GetTotalCents()}.OrderEvent()), nil
}

func (o Order) Confirm(_ context.Context, cmd *shopv1.ConfirmOrderRequest) ([]*shopv1.OrderEvent, error) {
	if o.Status != shopv1.OrderStatus_ORDER_STATUS_OPEN {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the order is not open")
	}
	return urdr.Events(shopv1.Confirmed_builder{OrderId: cmd.GetOrderId(), Email: o.Email}.OrderEvent()), nil
}

func (o Order) Cancel(_ context.Context, _ *shopv1.CancelOrderRequest) ([]*shopv1.OrderEvent, error) {
	if o.Status == shopv1.OrderStatus_ORDER_STATUS_CANCELLED {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "the order is already cancelled")
	}
	return urdr.Events(shopv1.Cancelled_builder{}.OrderEvent()), nil
}

// Get answers GetOrder from the order's state.
func (o Order) Get(_ context.Context, q *shopv1.GetOrderRequest) (*shopv1.GetOrderResponse, error) {
	return shopv1.GetOrderResponse_builder{Order: shopv1.Order_builder{
		OrderId: q.GetOrderId(), Email: o.Email, TotalCents: o.TotalCents, Status: o.Status,
	}.Build()}.Build(), nil
}

//go:embed schema.sql
var schema string

// OrderDB is the application's database. It is another connection, and can be
// another server, than the one that stores the events. Views adds the evidence
// that the list needs.
type OrderDB struct {
	*pgreceipts.Views
	pool *pgxpool.Pool
}

// OpenDB connects to the application's database and creates its tables. That
// comes before urdr.Run, which registers the list in them.
func OpenDB(ctx context.Context, url string) (*OrderDB, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := pool.Exec(ctx, pgreceipts.ViewSchema+schema); err != nil {
		pool.Close()
		return nil, err
	}
	return &OrderDB{pgreceipts.NewViews(pool), pool}, nil
}

// Close closes the connections.
func (db *OrderDB) Close() { db.pool.Close() }

// Mail sends receipts. Deliver returns nil only once the message is accepted,
// and sends nothing for a key it has accepted before.
type Mail interface {
	Deliver(ctx context.Context, key, orderID, email string) error
}

// App returns the application for urdr.Config.
func App(db *OrderDB, mail Mail) func(urdr.Cell, ...urdr.Option) (*urdr.App, urdr.Server) {
	return func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
		app := urdr.New(cell, opts...)
		orders := shopv1.NewOrderStream[Order](app)

		// To change what the list holds, add a generation with a table of its own
		// and move the queries and the Action to it with ops.BeginSwitch. After a
		// restore of the event database, use ops.BeginRebuild.
		list := urdr.NewTrackedView(app, "order-list", "v1", db)
		urdr.ProjectBatch(list, orders, updateList)

		notify := urdr.NewAction(app, "notifications")
		urdr.On(notify, orders, (*shopv1.OrderEvent).GetConfirmed, "confirmation",
			func(ctx context.Context, a urdr.ActionContext, e *shopv1.Confirmed) error {
				return mail.Deliver(ctx, a.Effect("receipt-mail"), e.GetOrderId(), e.GetEmail())
			},
			// The mail points to the list, which must show the order as confirmed.
			urdr.WithPublicView(list))

		server := struct {
			shopv1.OrderServiceCommands
			shopv1.OrderServiceQueries
		}{
			// Everyone may change every order here. Put your own check in its place.
			shopv1.BindOrderServiceCommands(
				shopv1.NewOrderServicePlaceOrderCommand(orders, Order.Place, urdr.WithoutAuthorization),
				shopv1.NewOrderServiceConfirmOrderCommand(orders, Order.Confirm, urdr.WithoutAuthorization),
				shopv1.NewOrderServiceCancelOrderCommand(orders, Order.Cancel, urdr.WithoutAuthorization),
			),
			shopv1.BindOrderServiceQueries(
				shopv1.NewOrderServiceGetOrderQuery(orders, Order.Get),
				shopv1.NewOrderServiceListOrdersQuery(list, listOrders),
			),
		}
		return app, urdr.Server{
			Services: []urdr.ServeOption{shopv1connect.ServeOrderServiceWithResend(server)},
			Admin:    []urdr.AdminOption{urdr.AdminStreams(orders), urdr.ServeReflection(), admin.Console("/")},
		}
	}
}

// updateList applies events that the list does not have yet. Its statements
// commit together with the evidence of these events.
func updateList(ctx context.Context, tx pgx.Tx, batch []urdr.Envelope[*shopv1.OrderEvent]) error {
	var b pgx.Batch
	for _, e := range batch {
		switch e.Event.WhichEvent() {
		case shopv1.OrderEvent_Placed_case:
			b.Queue(`INSERT INTO order_list_v1 (order_id, email, total_cents, confirmed) VALUES ($1, $2, $3, false)`,
				e.ID, e.Event.GetPlaced().GetEmail(), e.Event.GetPlaced().GetTotalCents())
		case shopv1.OrderEvent_Confirmed_case:
			b.Queue(`UPDATE order_list_v1 SET confirmed = true WHERE order_id = $1`, e.ID)
		case shopv1.OrderEvent_Cancelled_case:
			b.Queue(`DELETE FROM order_list_v1 WHERE order_id = $1`, e.ID)
		}
	}
	return tx.SendBatch(ctx, &b).Close()
}

// listOrders reads the list in the snapshot that proved it is up to date.
func listOrders(ctx context.Context, tx pgx.Tx, q *shopv1.ListOrdersRequest) (*shopv1.ListOrdersResponse, error) {
	page, err := urdr.Paginate(ctx, q.GetPageToken(), q.GetPageSize(), func(ctx context.Context, after *string, limit int) ([]*shopv1.Order, error) {
		rows, err := tx.Query(ctx, `SELECT order_id, email, total_cents, confirmed FROM order_list_v1
			WHERE email = $1 AND ($2::text IS NULL OR order_id > $2) ORDER BY order_id LIMIT $3`, q.GetEmail(), after, limit)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*shopv1.Order, error) {
			o := shopv1.Order_builder{Status: shopv1.OrderStatus_ORDER_STATUS_OPEN}
			var confirmed bool
			err := row.Scan(&o.OrderId, &o.Email, &o.TotalCents, &confirmed)
			if confirmed {
				o.Status = shopv1.OrderStatus_ORDER_STATUS_CONFIRMED
			}
			return o.Build(), err
		})
	}, (*shopv1.Order).GetOrderId)
	if err != nil {
		return nil, err
	}
	return shopv1.ListOrdersResponse_builder{Orders: page.Items, NextPageToken: page.Next}.Build(), nil
}
