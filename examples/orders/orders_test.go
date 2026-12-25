package orders_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/orders"
	shopv1 "github.com/mashiro/urdr/examples/orders/gen/shop/v1"
	"github.com/mashiro/urdr/examples/orders/gen/shop/v1/shopv1connect"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// mailbox accepts each key once and loses its first answer.
type mailbox struct {
	mu   sync.Mutex
	sent map[string]string
	lost bool
}

func (m *mailbox) Deliver(_ context.Context, key, orderID, email string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sent[key] = orderID + " " + email
	if !m.lost {
		m.lost = true
		return errors.New("the answer was lost")
	}
	return nil
}

func TestOrders(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	db, err := orders.OpenDB(ctx, postgrestest.Pool(t).Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mail := &mailbox{sent: map[string]string{}}
	app, server := orders.App(db, mail)(postgrestest.Open(t, postgres.WithShards(4)))
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	srv := httptest.NewServer(app.Handler(server.Services...))
	defer srv.Close()
	conn := connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))
	c := shopv1connect.NewOrderServiceClient(conn)

	list := func(after string) []*shopv1.Order {
		t.Helper()
		out, err := c.ListOrders(ctx, shopv1.ListOrdersRequest_builder{Email: "a@example.com", After: after}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.GetOrders()
	}
	placed, err := c.PlaceOrder(ctx, shopv1.PlaceOrderRequest_builder{Email: "a@example.com", TotalCents: 1200}.Build())
	if err != nil {
		t.Fatal(err)
	}
	id := placed.GetOrderId()
	if got := list(placed.GetToken()); len(got) != 1 || got[0].GetOrderId() != id || got[0].GetStatus() != shopv1.OrderStatus_ORDER_STATUS_OPEN {
		t.Fatalf("after placing: %v", got)
	}
	confirmed, err := c.ConfirmOrder(ctx, shopv1.ConfirmOrderRequest_builder{OrderId: id}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got := list(confirmed.GetToken()); len(got) != 1 || got[0].GetStatus() != shopv1.OrderStatus_ORDER_STATUS_CONFIRMED {
		t.Fatalf("after confirming: %v", got)
	}
	cancelled, err := c.CancelOrder(ctx, shopv1.CancelOrderRequest_builder{OrderId: id}.Build())
	if err != nil {
		t.Fatal(err)
	}
	// The order left the list. That it was once there stays proven.
	for _, token := range []string{cancelled.GetToken(), placed.GetToken()} {
		if got := list(token); len(got) != 0 {
			t.Fatalf("after cancelling: %v", got)
		}
	}
	_, err = c.ListOrders(ctx, shopv1.ListOrdersRequest_builder{Email: "a@example.com", After: "x"}.Build())
	if connect.CodeOf(err) != connect.CodeInvalidArgument || urdr.AppliedStatusOf(err) != urdr.AppliedUnknown {
		t.Error("a made-up token:", err)
	}

	// The generated client sends an order again after it lost the answer.
	place := shopv1.NewOrderServicePlaceOrderClient(urdrv1connect.NewCommandServiceClient(conn))
	prepared, err := place.Prepare(ctx, shopv1.PlaceOrderRequest_builder{Email: "b@example.com", TotalCents: 500}.Build())
	if err != nil {
		t.Fatal(err)
	}
	first, err := place.Execute(ctx, prepared)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := place.Execute(ctx, prepared); err != nil || again.GetOrderId() != first.GetOrderId() {
		t.Errorf("placing again: %v, %v, want order %s", again, err, first.GetOrderId())
	}

	urdrtest.Settle(t, app)
	mail.mu.Lock()
	defer mail.mu.Unlock()
	if len(mail.sent) != 1 {
		t.Errorf("sent %v, want one receipt", mail.sent)
	}
	for _, m := range mail.sent {
		if m != id+" a@example.com" {
			t.Errorf("sent %q", m)
		}
	}
}
