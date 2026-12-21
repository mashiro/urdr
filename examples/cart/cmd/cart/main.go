// Command cart serves the example application, and its events for other
// services to follow, on PostgreSQL at DATABASE_URL, at ADDR (":8080" by
// default), and AdminService, with gRPC reflection and the web console, at
// 127.0.0.1:9090. It sends traces, metrics and logs over OTLP as the OTEL_*
// environment variables say (urdr's otel package).
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	s, closeStore, err := openStore(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer closeStore()
	// The SDK is set up before the App is made, not when it serves, so that
	// the migration cart.New runs is traced too.
	stopTelemetry, err := otel.Start(ctx, otel.WithServiceName("urdr-example-cart"))
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = stopTelemetry(flush)
	}()
	app, services, err := cart.New(ctx, s, urdr.WithExtensions(otel.New(otel.WithoutSDKSetup())))
	if err != nil {
		log.Fatal(err)
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":8080")
	slog.InfoContext(ctx, "cart: serving", "addr", addr)
	if err := app.Serve(ctx, addr, services...); err != nil {
		log.Fatal(err)
	}
}

// openStore opens the PostgreSQL store adapter for DATABASE_URL.
func openStore(ctx context.Context, url string) (urdr.Cell, func(), error) {
	if !strings.HasPrefix(url, "postgres://") && !strings.HasPrefix(url, "postgresql://") {
		return nil, nil, fmt.Errorf("DATABASE_URL %q: want postgres://... (PostgreSQL)", url)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, nil, err
	}
	// The queries' spans go to the global tracer provider, which urdr's
	// otel extension sets up when app.Serve starts.
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	cell, err := postgres.NewCell(ctx, pool, []string{"cart"})
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	return cell, func() { _ = cell.Close() }, nil
}
