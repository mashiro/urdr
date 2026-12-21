// Command server serves TaskService at ADDR (":8080" by default) on
// PostgreSQL at DATABASE_URL (postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable
// by default), letting in the users of USERS ("alice:token,bob:token"), and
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
	"maps"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres"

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
	s, closeStore, err := openStore(ctx, cmp.Or(os.Getenv("DATABASE_URL"), "postgres://postgres:urdr@127.0.0.1:55432/postgres?sslmode=disable"))
	if err != nil {
		return err
	}
	defer closeStore()
	var opts []urdr.Option
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		// The SDK is set up before the App is made, not when it serves, so
		// that the migration tasks.New runs is traced too.
		stopTelemetry, err := otel.Start(ctx, otel.WithServiceName("starter"))
		if err != nil {
			return err
		}
		defer func() {
			flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_ = stopTelemetry(flush)
		}()
		opts = append(opts, urdr.WithExtensions(otel.New(otel.WithoutSDKSetup())))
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
		cors, err := corsOrigins(origins)
		if err != nil {
			return err
		}
		serve = append(serve, cors)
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
		if _, ok := users[user]; ok || slices.Contains(slices.Collect(maps.Values(users)), token) {
			return nil, fmt.Errorf("USERS %q: a user or a token appears twice", s)
		}
		users[user] = token
	}
	return users, nil
}

// corsOrigins returns urdr.CORS for CORS_ORIGINS: origins
// (scheme://host[:port], or * alone for any), separated by commas. What
// CORS panics on, a mistake in the variable, comes back as an error.
func corsOrigins(s string) (opt urdr.ServeOption, err error) {
	var origins []string
	for o := range strings.SplitSeq(s, ",") {
		origins = append(origins, strings.TrimSpace(o))
	}
	if len(origins) > 1 && slices.Contains(origins, "*") {
		return nil, fmt.Errorf("CORS_ORIGINS %q: * allows any origin alone", s)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("CORS_ORIGINS %q: %v", s, r)
		}
	}()
	return urdr.CORS(origins...), nil
}

// openStore opens the PostgreSQL store adapter for dsn.
func openStore(ctx context.Context, dsn string) (urdr.Cell, func(), error) {
	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		return nil, nil, fmt.Errorf("DATABASE_URL %q: want postgres://... (PostgreSQL)", dsn)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, nil, err
	}
	// The background work holds connections of its own (app.Run), so the
	// pool needs more than pgxpool's default of one per CPU; the URL's
	// pool_max_conns sets it.
	if !strings.Contains(dsn, "pool_max_conns") {
		cfg.MaxConns = 20
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	cell, err := postgres.NewCell(ctx, pool, []string{"task"})
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	return cell, func() { _ = cell.Close() }, nil
}
