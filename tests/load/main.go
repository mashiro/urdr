// Command load runs the PostgreSQL target for the k6 workloads.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func writerSetting(name string) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a nonnegative integer, got %q", name, raw)
	}
	return n, nil
}

// loadDatabases keeps the stores available to the SDK's final status collection.
type loadDatabases struct {
	closeEvents func()
	reports     *pgxpool.Pool
}

func (db *loadDatabases) close() {
	if db.reports != nil {
		db.reports.Close()
	}
	if db.closeEvents != nil {
		db.closeEvents()
	}
}

func run(ctx context.Context) (err error) {
	var db loadDatabases
	defer db.close()
	shutdown, err := otel.Start(ctx, otel.WithServiceName("urdr-load"))
	if err != nil {
		return err
	}
	defer func() {
		flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		err = errors.Join(err, shutdown(flush))
	}()
	if urls := strings.Fields(os.Getenv("LOAD_EVENT_URLS")); len(urls) > 0 {
		return db.serveCluster(ctx, urls)
	}
	checkpointWriters, err := writerSetting("CHECKPOINT_WRITERS")
	if err != nil {
		return err
	}
	reportWriters, err := writerSetting("REPORT_WRITERS")
	if err != nil {
		return err
	}
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	db.closeEvents = pool.Close
	db.reports, err = pgxpool.New(ctx, os.Getenv("REPORT_URL"))
	if err != nil {
		return err
	}
	events := postgres.New(pool, postgres.WithCheckpointWriters(checkpointWriters))
	app, service, err := newServer(ctx, events, db.reports, reportWriters,
		urdr.WithExtensions(otel.New(otel.WithoutSDKSetup())))
	if err != nil {
		return err
	}
	return app.Serve(ctx, os.Getenv("ADDR"), service)
}
