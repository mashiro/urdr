package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"
)

// openLoadCluster opens the same ordered list of event stores on every replica.
// Database nodes create their event database last, after directory and reports.
func openLoadCluster(ctx context.Context, directory string, urls []string) (*postgres.Cluster, func(), error) {
	if directory == "" || len(urls) == 0 {
		return nil, nil, fmt.Errorf("missing directory or event databases")
	}
	ready, cancel := context.WithTimeout(ctx, 12*time.Minute)
	defer cancel()
	members := make(map[string]*postgres.Store, len(urls))
	closeMembers := func() {
		for _, db := range members {
			db.Close()
		}
	}
	for i, url := range urls {
		name := fmt.Sprintf("event-%04d", i)
		db, err := waitForStore(ready, url, name)
		if err != nil {
			closeMembers()
			return nil, nil, fmt.Errorf("event database %d: %w", i, err)
		}
		members[name] = db
	}
	dir, err := waitForStore(ready, directory, "directory")
	if err != nil {
		closeMembers()
		return nil, nil, err
	}
	cluster, err := postgres.OpenCluster(ctx, dir, postgres.ClusterConfig{Domain: "carts", StreamType: "cart"}, members)
	if err != nil {
		dir.Close()
		closeMembers()
		return nil, nil, err
	}
	return cluster, func() { cluster.Close(); dir.Close(); closeMembers() }, nil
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

func waitForStore(ctx context.Context, url, name string) (*postgres.Store, error) {
	pool, err := loadPool(ctx, url, name)
	if err != nil {
		return nil, err
	}
	for {
		err = pool.Ping(ctx)
		if err == nil {
			return postgres.New(pool), nil
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, fmt.Errorf("%w (last ping: %v)", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}

func (db *loadDatabases) serveCluster(ctx context.Context, urls []string) error {
	cluster, closeAll, err := openLoadCluster(ctx, os.Getenv("LOAD_DIRECTORY_URL"), urls)
	if err != nil {
		return err
	}
	db.closeEvents = closeAll
	if err := cluster.WaitRebalanced(ctx); err != nil {
		return err
	}
	db.reports, err = loadPool(ctx, os.Getenv("REPORT_URL"), "reports")
	if err != nil {
		return err
	}
	var opts []urdr.Option
	if telemetryEnabled() {
		opts = append(opts, urdr.WithExtensions(otel.New(otel.WithoutSDKSetup(),
			otel.WithTracerProvider(otelapi.GetTracerProvider()), otel.WithMeterProvider(otelapi.GetMeterProvider()))))
	}
	app, handler, err := bindServer(ctx, urdr.NewCluster(cluster, opts...), db.reports, 0)
	if err != nil {
		return err
	}
	return app.Serve(ctx, os.Getenv("ADDR"), handler)
}
