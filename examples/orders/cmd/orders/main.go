// Command orders serves OrderService. Set DATABASE_URL, a postgres:// URL, for
// the events and the list (urdr.Run).
package main

import (
	"context"
	"log/slog"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/orders"
	"github.com/mashiro/urdr/store/postgres"
)

// logMail stands in for a mail service that keeps the keys it has accepted.
type logMail struct{}

func (logMail) Deliver(ctx context.Context, key, orderID, email string) error {
	slog.InfoContext(ctx, "receipt", "key", key, "order", orderID, "to", email)
	return nil
}

func main() {
	urdr.Run(urdr.Config{Open: postgres.Open, App: orders.App(logMail{})})
}
