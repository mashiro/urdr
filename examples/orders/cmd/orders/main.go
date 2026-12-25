// Command orders serves OrderService. Set DATABASE_URL, a postgres:// URL, for
// the events (urdr.Run) and ORDERS_DATABASE_URL for the order list. They can
// name different servers.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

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
	db, err := orders.OpenDB(context.Background(), os.Getenv("ORDERS_DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "ORDERS_DATABASE_URL:", err)
		os.Exit(1)
	}
	defer db.Close()
	urdr.Run(urdr.Config{Open: postgres.Open, App: orders.App(db, logMail{})})
}
