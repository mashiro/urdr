// Command load runs the PostgreSQL target for the k6 workloads.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	shutdown, err := otel.Start(ctx, otel.WithServiceName("urdr-load"))
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = shutdown(flush)
	}()
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	reports, err := pgxpool.New(ctx, os.Getenv("REPORT_URL"))
	if err != nil {
		return err
	}
	defer reports.Close()
	app, service, err := newServer(ctx, postgres.New(pool), reports, urdr.WithExtensions(otel.New(otel.WithoutSDKSetup())))
	if err != nil {
		return err
	}
	return app.Serve(ctx, os.Getenv("ADDR"), service)
}
