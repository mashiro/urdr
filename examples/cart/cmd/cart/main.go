// Command cart serves the example application, and its events for other
// services to follow, on DATABASE_URL (postgres://... or sqlite:<path>), at
// ADDR (":8080" by default), and AdminService, with gRPC reflection and the
// web console, at 127.0.0.1:9090. It sends traces,
// metrics and logs over OTLP as the OTEL_* environment variables say
// (urdr's otel package).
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

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/sqlite"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	s, closeStore, err := openStore(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer closeStore()
	app, services, err := cart.New(ctx, s,
		urdr.WithExtensions(otel.New(otel.WithServiceName("urdr-example-cart"))))
	if err != nil {
		log.Fatal(err)
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":8080")
	slog.InfoContext(ctx, "cart: serving", "addr", addr)
	if err := app.Serve(ctx, addr, services...); err != nil {
		log.Fatal(err)
	}
}

// openStore opens the adapter for the database the URL names: PostgreSQL
// for postgres://..., or a SQLite file, created if missing, for
// sqlite:<path>.
func openStore(ctx context.Context, url string) (store.Store, func(), error) {
	switch {
	case strings.HasPrefix(url, "postgres://"), strings.HasPrefix(url, "postgresql://"):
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
		return postgres.New(pool), pool.Close, nil
	case strings.HasPrefix(url, "sqlite:"):
		s, err := sqlite.Open(strings.TrimPrefix(url, "sqlite:"))
		if err != nil {
			return nil, nil, err
		}
		return s, func() { _ = s.Close() }, nil
	default:
		return nil, nil, fmt.Errorf("DATABASE_URL %q: want postgres://... or sqlite:<path>", url)
	}
}
