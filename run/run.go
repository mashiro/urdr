// Package run starts an urdr application with an explicit database
// opener and server options. Only Main installs signal handlers and exits.
package run

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run/internal/dburl"
)

// Config selects the database opener and the application to serve. Its Default
// fields give way to environment variables.
type Config struct {
	// Open opens DATABASE_URL, e.g. run/postgres's Open. Required, as App is.
	Open OpenCell
	// App registers streams and handlers. Apply the supplied options to
	// urdr.New and leave the Cell open for Run to close.
	App func(urdr.Cell, ...urdr.Option) (*urdr.App, Server)
	// DefaultAddr is the application listener when ADDR is empty. It defaults to :8080.
	DefaultAddr string
	// DefaultURL applies when DATABASE_URL is empty. Empty requires a URL.
	DefaultURL string
	// CORS lets in the browser origins listed in CORS_ORIGINS, separated by
	// commas. Without it, or with none listed, no other origin is let in.
	CORS bool
	// Telemetry starts before opening storage. Run flushes it last.
	Telemetry Telemetry
}

// Telemetry starts instrumentation and returns an optional App option and
// shutdown function. Returning three nil values disables instrumentation.
type Telemetry func(context.Context) (urdr.Option, func(context.Context) error, error)

// Server describes what to serve after migration and a successful check.
type Server struct {
	Services []urdr.ServeOption
	// Admin enables the separate admin listener when non-nil, on ADMIN_ADDR
	// (127.0.0.1:9090 by default).
	Admin []urdr.AdminOption
	// AfterMigrate can restore application state before serving requests.
	AfterMigrate func(context.Context) error
}

// OpenCell validates the database URL and opens a Cell. Run owns the Cell on success.
type OpenCell func(context.Context, string) (urdr.Cell, error)

// Main runs until interrupt or SIGTERM. It reports errors to stderr and exits 1.
func Main(cfg Config) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := Run(ctx, cfg)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Run reads the environment, starts telemetry, opens storage, builds the
// App, migrates, checks and serves until ctx ends. It closes the App and
// Cell before flushing telemetry, joining cleanup errors with any failure.
func Run(ctx context.Context, cfg Config) (err error) {
	env, err := readEnv(cfg)
	if err != nil {
		return err
	}
	var opts []urdr.Option
	if cfg.Telemetry != nil {
		opt, stop, startErr := cfg.Telemetry(ctx)
		if startErr != nil {
			return startErr
		}
		if stop != nil {
			defer func() {
				flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer cancel()
				err = errors.Join(err, stop(flush))
			}()
		}
		if opt != nil {
			opts = append(opts, opt)
		}
	}
	cell, err := cfg.Open(ctx, env.databaseURL)
	if errors.Is(err, dburl.ErrInvalid) {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cell.Close()) }()
	app, server := cfg.App(cell, opts...)
	defer func() { err = errors.Join(err, app.Close()) }()
	if err := app.Migrate(ctx); err != nil {
		return err
	}
	if err := app.Check(ctx); err != nil {
		return err
	}
	if server.AfterMigrate != nil {
		if err := server.AfterMigrate(ctx); err != nil {
			return err
		}
	}
	serve := append(slices.Clip(server.Services), env.options...)
	if server.Admin != nil {
		serve = append(serve, urdr.AdminServer(env.adminAddr, server.Admin...))
	}
	slog.InfoContext(ctx, "serving", "addr", env.addr)
	return app.Serve(ctx, env.addr, serve...)
}
