package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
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
		db, err := waitForStore(ready, url)
		if err != nil {
			closeMembers()
			return nil, nil, fmt.Errorf("event database %d: %w", i, err)
		}
		members[fmt.Sprintf("event-%04d", i)] = db
	}
	dir, err := postgres.Open(ctx, directory)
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

func waitForStore(ctx context.Context, url string) (*postgres.Store, error) {
	pool, err := pgxpool.New(ctx, url)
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

func serveCluster(ctx context.Context, urls []string) error {
	cluster, closeAll, err := openLoadCluster(ctx, os.Getenv("LOAD_DIRECTORY_URL"), urls)
	if err != nil {
		return err
	}
	defer closeAll()
	if err := cluster.WaitRebalanced(ctx); err != nil {
		return err
	}
	reports, err := pgxpool.New(ctx, os.Getenv("REPORT_URL"))
	if err != nil {
		return err
	}
	defer reports.Close()
	app, handler, err := bindServer(ctx, urdr.NewCluster(cluster), reports, 0)
	if err != nil {
		return err
	}
	return app.Serve(ctx, os.Getenv("ADDR"), handler)
}
