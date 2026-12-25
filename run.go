package urdr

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

	"github.com/mashiro/urdr/internal/dburl"
)

// Config is what Run serves. It has no address, database URL or other setting
// that differs between environments: those are environment variables (Run).
type Config struct {
	// Open opens the storage DATABASE_URL names, e.g. Open of store/postgres
	// or store/foundationdb. Required.
	Open OpenCell
	// App registers streams and handlers on a new App and says what to
	// serve. Pass the options it is given to New: they carry Telemetry's
	// instrumentation, which is lost without them. Leave the Cell and the
	// App open for Run to close. Required.
	App func(Cell, ...Option) (*App, Server)
	// Telemetry, if not nil, starts before the storage opens and is flushed
	// last, e.g. otel.Startup("cart").
	Telemetry Telemetry
}

// Telemetry starts instrumentation and returns an optional App option and
// shutdown function. Returning three nil values disables instrumentation.
type Telemetry func(context.Context) (Option, func(context.Context) error, error)

// Server describes what to serve after migration and a successful check.
type Server struct {
	// Services are the options Run gives App.Serve: services, and others such
	// as Middleware and RunWith. Without any it serves only GET /readyz.
	Services []ServeOption
	// Admin, if not nil, makes Run serve the admin server on ADMIN_ADDR with
	// these options. Do not put an AdminServer in Services as well.
	Admin []AdminOption
	// AfterMigrate, if not nil, runs each time the process starts, after
	// migration and before background work and requests, e.g. to restore an index
	// kept in memory. An error stops startup.
	AfterMigrate func(context.Context) error
}

// OpenCell opens the Cell a database URL names. Run closes the Cell.
type OpenCell func(ctx context.Context, url string) (Cell, error)

// Run serves an application until interrupt or SIGTERM. It is all a main
// function needs: it prints an error to stderr and exits with status 1. To
// handle signals and errors yourself, call RunContext; to control each step,
// call New, App.Migrate and App.Serve. It is not App.Run, which runs only an
// App's Views, Actions, relays and scheduled commands, and serves nothing.
//
// It reads these environment variables. Those that are not set it takes from
// the files .env.local and .env in the working directory, if they exist, the
// first winning. It also reads those of the environment APP_ENV names,
// "development" by default: .env.development.local before both, and
// .env.development between them. With APP_ENV=test it leaves out .env.local.
// APP_ENV itself must be in the environment: set in a file, it chooses none.
// A variable set to nothing counts as set, and gets its default.
//
//   - DATABASE_URL: the storage, passed to Config.Open. Required.
//   - ADDR: the address to serve on, "127.0.0.1:8080" by default, which only
//     this host reaches. Set ":8080" to serve others, as in a container.
//   - ADMIN_ADDR: the admin server's address, "127.0.0.1:9090" by default.
//     Used only when Server.Admin is set, but a malformed one always stops
//     startup.
//   - CORS_ORIGINS: the browser origins to allow (CORS), separated by
//     commas, or "*" alone. None by default. They add to those of a CORS in
//     Server.Services; "*" in one and other origins in the other stop startup.
func Run(cfg Config) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := RunContext(ctx, cfg)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// RunContext is Run until ctx ends, returning the error. It installs no
// signal handlers. It sets the variables of the .env files in the process's
// environment, where Config's functions can read them, then starts
// telemetry, opens the storage, builds the App, migrates, checks and serves.
// It closes the App and then the Cell before flushing telemetry, joining
// cleanup errors with any failure.
func RunContext(ctx context.Context, cfg Config) (err error) {
	if err := loadDotEnv(); err != nil {
		return err
	}
	env, err := readEnv(cfg)
	if err != nil {
		return err
	}
	var opts []Option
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
	if app == nil {
		return errors.New("urdr: Config.App returned a nil App")
	}
	defer func() { err = errors.Join(err, app.Close()) }()
	// The program's own CORS mistakes, and a second AdminServer below, panic
	// before migrating rather than in Serve.
	newCORS(newServeConfig(server.Services).origins)
	serve := append(slices.Clip(server.Services), env.options...)
	if server.Admin != nil {
		serve = append(serve, AdminServer(env.adminAddr, server.Admin...))
	}
	if mixesEvery(newServeConfig(serve).origins) {
		return errors.New(`CORS_ORIGINS: "*" cannot be combined with other origins; Server.Services has a CORS too`)
	}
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
	if waiting, err := app.prepareLists(ctx); err != nil {
		return err
	} else if waiting != nil {
		slog.WarnContext(ctx, "urdr: a list cannot be read before the emission contract has its stream type", "err", waiting)
	}
	slog.InfoContext(ctx, "serving", "addr", env.addr)
	return app.Serve(ctx, env.addr, serve...)
}
