// Command cart serves the example application, and its events for other
// services to follow, on DATABASE_URL, at ADDR (":8080" by default), and
// AdminService, with gRPC reflection and the web console, at
// 127.0.0.1:9090. It sends traces,
// metrics and logs over OTLP as the OTEL_* environment variables say
// (urdrotel).
package main

import (
	"cmp"
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	"github.com/mashiro/urdr/urdrotel"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	// The queries' spans go to the global tracer provider, which urdrotel
	// sets up when app.Serve starts.
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	app, services, err := cart.New(ctx, pool,
		urdr.WithExtensions(urdrotel.New(urdrotel.WithServiceName("urdr-example-cart"))))
	if err != nil {
		log.Fatal(err)
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":8080")
	slog.InfoContext(ctx, "cart: serving", "addr", addr)
	if err := app.Serve(ctx, addr, services...); err != nil {
		log.Fatal(err)
	}
}
