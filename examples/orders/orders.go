// Package orders demonstrates a list of orders by customer, a limit on a customer's
// open orders and a receipt mail.
package orders

import (
	"context"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	shopv1 "github.com/mashiro/urdr/examples/orders/gen/shop/v1"
	"github.com/mashiro/urdr/examples/orders/gen/shop/v1/shopv1connect"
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

// maxOpen is how many orders a customer can have that are not confirmed.
const maxOpen = 3

// Place gets the open orders of the customer.
func (o Order) Place(_ context.Context, cmd *shopv1.PlaceOrderRequest, open []*shopv1.Order) ([]*shopv1.OrderEvent, error) {
	if len(open) >= maxOpen {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "confirm or cancel one of your %d open orders first", len(open))
	}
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
	return shopv1.GetOrderResponse_builder{Order: o.message(q.GetOrderId())}.Build(), nil
}

// Row is the order in the list, which a cancelled one leaves.
func (o Order) Row(id string) *shopv1.Order {
	if o.Status == shopv1.OrderStatus_ORDER_STATUS_CANCELLED {
		return nil
	}
	return o.message(id)
}

// OpenRow is the order in the list that Place decides on.
func (o Order) OpenRow(id string) *shopv1.Order {
	if o.Status != shopv1.OrderStatus_ORDER_STATUS_OPEN {
		return nil
	}
	return o.message(id)
}

func (o Order) message(id string) *shopv1.Order {
	return shopv1.Order_builder{OrderId: id, Email: o.Email, TotalCents: o.TotalCents, Status: o.Status}.Build()
}

// Mail sends receipts. Deliver returns nil only once the message is accepted,
// and sends nothing for a key it has accepted before.
type Mail interface {
	Deliver(ctx context.Context, key, orderID, email string) error
}

// App returns the application for urdr.Config.
func App(mail Mail) func(urdr.Cell, ...urdr.Option) (*urdr.App, urdr.Server) {
	return func(cell urdr.Cell, opts ...urdr.Option) (*urdr.App, urdr.Server) {
		app := urdr.New(cell, opts...)
		orders := shopv1.NewOrderStream[Order](app)

		// The Cell changes a row together with the order's events. If Row changes,
		// pass urdr.WithListVersion.
		list := urdr.NewList(orders, "orders", Order.Row)
		byEmail := urdr.By(list, "email", (*shopv1.Order).GetEmail)

		// The order commits only if these are still the customer's open ones.
		open := urdr.By(urdr.NewList(orders, "open", Order.OpenRow), "email", (*shopv1.Order).GetEmail)
		openOrders := urdr.RowsBy(open, (*shopv1.PlaceOrderRequest).GetEmail)

		notify := urdr.NewAction(app, "notifications")
		urdr.On(notify, orders, (*shopv1.OrderEvent).GetConfirmed, "confirmation",
			func(ctx context.Context, a urdr.ActionContext, e *shopv1.Confirmed) error {
				return mail.Deliver(ctx, a.Effect("receipt-mail"), e.GetOrderId(), e.GetEmail())
			})

		server := struct {
			shopv1.OrderServiceCommands
			shopv1.OrderServiceQueries
		}{
			// Everyone may change every order here. Put your own check in its place.
			shopv1.BindOrderServiceCommands(
				shopv1.NewOrderServicePlaceOrderCommandWith(orders, openOrders, Order.Place, urdr.WithoutAuthorization),
				shopv1.NewOrderServiceConfirmOrderCommand(orders, Order.Confirm, urdr.WithoutAuthorization),
				shopv1.NewOrderServiceCancelOrderCommand(orders, Order.Cancel, urdr.WithoutAuthorization),
			),
			shopv1.BindOrderServiceQueries(
				shopv1.NewOrderServiceGetOrderQuery(orders, Order.Get),
				shopv1.NewOrderServiceListOrdersQuery(byEmail),
			),
		}
		return app, urdr.Server{
			Services: []urdr.ServeOption{shopv1connect.ServeOrderServiceWithResend(server)},
			Admin:    []urdr.AdminOption{urdr.AdminStreams(orders), urdr.ServeReflection(), admin.Console("/")},
		}
	}
}
