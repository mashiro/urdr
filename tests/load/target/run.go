// Package target serves the cart workload with the Cell chosen by the caller.
package target

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/otel"
)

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

// Run serves the cart API and maintains SKU totals in the reports database.
// It opens the Cell after starting telemetry and closes it after the final export.
func Run(ctx context.Context, open func(context.Context) (urdr.Cell, error)) (err error) {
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
	reportWriters, err := writerSetting("REPORT_WRITERS")
	if err != nil {
		return err
	}
	cell, err := open(ctx)
	if err != nil {
		return err
	}
	db.closeEvents = func() { _ = cell.Close() }
	db.reports, err = Pool(ctx, os.Getenv("REPORT_URL"), "reports")
	if err != nil {
		return err
	}
	opts := []urdr.Option{urdr.WithExtensions(otel.New(otel.WithoutSDKSetup(), otel.WithTracerProvider(otelapi.GetTracerProvider()), otel.WithMeterProvider(otelapi.GetMeterProvider())))}
	app, service, err := newServer(ctx, cell, db.reports, reportWriters, opts...)
	if err != nil {
		return err
	}
	return app.Serve(ctx, os.Getenv("ADDR"), service)
}

func telemetryEnabled() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true")
}

// Pool opens a PostgreSQL connection pool with load test telemetry.
func Pool(ctx context.Context, url, name string) (*pgxpool.Pool, error) {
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
