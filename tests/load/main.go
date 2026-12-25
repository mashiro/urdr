// Command load runs the PostgreSQL target for the k6 workloads.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/tests/load/target"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	return target.Run(ctx, func(ctx context.Context) (urdr.Cell, error) {
		pool, err := target.Pool(ctx, os.Getenv("DATABASE_URL"), "events")
		if err != nil {
			return nil, err
		}
		cell, err := postgres.NewCell(ctx, pool)
		if err != nil {
			pool.Close()
		}
		return cell, err
	})
}
