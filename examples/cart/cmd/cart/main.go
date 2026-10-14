// Command cart serves the example application, and its events for other
// services to follow, on DATABASE_URL, at ADDR (":8080" by default). It sends
// traces, metrics and logs over OTLP as the OTEL_* environment variables say
// (see telemetry.go).
package main

import (
	"cmp"
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"

	"connectrpc.com/otelconnect"
	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	shutdown, err := setupTelemetry(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	interceptor, err := otelconnect.NewServerInterceptor()
	if err != nil {
		log.Fatal(err)
	}
	app, services, err := cart.New(ctx, pool)
	if err != nil {
		log.Fatal(err)
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":8080")
	slog.InfoContext(ctx, "cart: serving", "addr", addr)
	if err := app.Serve(ctx, addr, append(services, urdr.Interceptors(interceptor))...); err != nil {
		log.Fatal(err)
	}
}
