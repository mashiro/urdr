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
	"net/http"
	"os"
	"os/signal"

	"connectrpc.com/otelconnect"
	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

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
	app, handler, err := cart.New(ctx, pool, interceptor)
	if err != nil {
		log.Fatal(err)
	}
	go app.Run(ctx)

	srv := &http.Server{Addr: cmp.Or(os.Getenv("ADDR"), ":8080"), Handler: handler, Protocols: new(http.Protocols)}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	slog.InfoContext(ctx, "cart: serving", "addr", srv.Addr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
