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
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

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
	checkpointWriters, err := writerSetting("CHECKPOINT_WRITERS")
	if err != nil {
		return err
	}
	reportWriters, err := writerSetting("REPORT_WRITERS")
	if err != nil {
		return err
	}
	pool, err := loadPool(ctx, os.Getenv("DATABASE_URL"), "events")
	if err != nil {
		return err
	}
	db.closeEvents = pool.Close
	db.reports, err = loadPool(ctx, os.Getenv("REPORT_URL"), "reports")
	if err != nil {
		return err
	}
	opts := []urdr.Option{urdr.WithExtensions(otel.New(otel.WithoutSDKSetup(), otel.WithTracerProvider(otelapi.GetTracerProvider()), otel.WithMeterProvider(otelapi.GetMeterProvider())))}
	var target *urdr.App
	if os.Getenv("LOAD_CELL") == "1" {
		cell, err := postgres.NewCell(ctx, pool, []string{"cart"})
		if err != nil {
			return err
		}
		db.closeEvents = func() { _ = cell.Close() }
		target = urdr.ConnectClient(cell, opts...)
	} else {
		target = urdr.New(postgres.New(pool, postgres.WithCheckpointWriters(checkpointWriters)), opts...)
	}
	app, service, err := bindServer(ctx, target, db.reports, reportWriters)
	if err != nil {
		return err
	}
	return app.Serve(ctx, os.Getenv("ADDR"), service)
}

func telemetryEnabled() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true")
}

func loadPool(ctx context.Context, url, name string) (*pgxpool.Pool, error) {
	if !telemetryEnabled() {
		return pgxpool.New(ctx, url)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	label := attribute.String("urdr.load.database", name)
	cfg.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithTracerAttributes(label), otelpgx.WithMeterAttributes(label))
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := otelpgx.RecordStats(pool, otelpgx.WithStatsAttributes(label)); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}
