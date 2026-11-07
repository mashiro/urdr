// Command server serves TaskService at ADDR (":8080" by default) on
// DATABASE_URL (postgres://..., or sqlite:<path>; sqlite:tasks.db by
// default), letting in the users of USERS ("alice:token,bob:token"), and
// browsers from the origins of CORS_ORIGINS ("http://localhost:5173,...")
// when it is set. It serves AdminService, with gRPC reflection and the web
// console, at ADMIN_ADDR (127.0.0.1:9090 by default). With
// OTEL_EXPORTER_OTLP_ENDPOINT set, it sends traces, metrics and logs over
// OTLP as the OTEL_* environment variables say.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	"github.com/mashiro/urdr/postgres"
	"github.com/mashiro/urdr/sqlite"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrotel"

	"github.com/mashiro/urdr/examples/starter/gen/tasks/v1/tasksv1connect"
	"github.com/mashiro/urdr/examples/starter/tasks"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	users, err := parseUsers(os.Getenv("USERS"))
	if err != nil {
		return err
	}
	s, closeStore, err := openStore(ctx, cmp.Or(os.Getenv("DATABASE_URL"), "sqlite:tasks.db"))
	if err != nil {
		return err
	}
	defer closeStore()
	var opts []urdr.Option
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		opts = append(opts, urdr.WithExtensions(urdrotel.New(urdrotel.WithServiceName("starter"))))
	}
	app, server, err := tasks.New(ctx, s, opts...)
	if err != nil {
		return err
	}

	serve := []urdr.ServeOption{
		tasksv1connect.ServeTaskService(server),
		urdr.Middleware(tasks.Authenticate(users)),
		urdr.AdminServer(cmp.Or(os.Getenv("ADMIN_ADDR"), "127.0.0.1:9090"),
			urdr.AdminStreams(server.Tasks), urdr.ServeReflection(), admin.Console("/")),
	}
	if origins := os.Getenv("CORS_ORIGINS"); origins != "" {
		var list []string
		for origin := range strings.SplitSeq(origins, ",") {
			list = append(list, strings.TrimSpace(origin))
		}
		serve = append(serve, urdr.CORS(list...))
	}
	addr := cmp.Or(os.Getenv("ADDR"), ":8080")
	slog.InfoContext(ctx, "serving", "addr", addr)
	return app.Serve(ctx, addr, serve...)
}

// parseUsers reads USERS: user:token pairs, separated by commas.
func parseUsers(s string) (map[string]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, errors.New("set USERS to user:token pairs, e.g. USERS=alice:dev-token")
	}
	users := map[string]string{}
	for pair := range strings.SplitSeq(s, ",") {
		user, token, ok := strings.Cut(strings.TrimSpace(pair), ":")
		if !ok || user == "" || token == "" {
			return nil, fmt.Errorf("USERS %q: want user:token pairs separated by commas", s)
		}
		users[user] = token
	}
	return users, nil
}

// openStore opens the adapter for the database the URL names: PostgreSQL
// for postgres://..., or a SQLite file, created if missing, for
// sqlite:<path>.
func openStore(ctx context.Context, url string) (store.Store, func(), error) {
	switch {
	case strings.HasPrefix(url, "postgres://"), strings.HasPrefix(url, "postgresql://"):
		pool, err := pgxpool.New(ctx, url)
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
