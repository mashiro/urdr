// Package urdr builds CQRS + Event Sourcing applications: commands decide
// events from a stream's state, projections turn events into tables, and
// queries read them. See docs/API.md.
//
// This package is the typed API: the generic types an application uses,
// and turning stored events into their typed handlers' arguments. What runs
// behind it, untyped, is internal/engine.
package urdr

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// App holds an application's streams and projections. Register them before
// calling Run and serving requests.
type App struct {
	engine      *engine.Engine
	telemetry   telemetry
	streams     map[string]bool
	projections map[string]bool
	inline      map[string][]recordHandler
	inlines     []*Inline
	background  []*Background
	reactors    []*Reactor
	// schemas are the projections' WithSchema, in the order they were
	// registered.
	schemas []schema

	extensions []Extension
	// What the extensions set: the providers, the interceptors around
	// the RPCs, and what runs when they start.
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	interceptors   []connect.ServerInterceptor
	starts         []func(context.Context) (func(context.Context) error, error)
	// running is set once Run starts.
	running atomic.Bool
}

// recordHandler applies one stored event to a projection.
type recordHandler func(ctx context.Context, tx *sql.Tx, r store.Record) error

// Option configures an App.
type Option func(*App)

// WithMaxAttempts sets how many times a command is decided before losing
// the race for its stream is reported as Aborted (5 by default, at least 1).
func WithMaxAttempts(n int) Option {
	return func(a *App) { a.engine.MaxAttempts = n }
}

// WithCommandIDRetention sets how long a command id's outcome is kept
// (forever by default).
func WithCommandIDRetention(d time.Duration) Option {
	return func(a *App) { a.engine.Retention = d }
}

// New returns an App storing its events through the database adapter.
func New(s store.Store, opts ...Option) *App {
	a := &App{
		engine:      engine.New(s),
		streams:     map[string]bool{},
		projections: map[string]bool{},
		inline:      map[string][]recordHandler{},
	}
	for _, opt := range opts {
		opt(a)
	}
	if a.engine.MaxAttempts < 1 {
		panic(fmt.Sprintf("urdr: WithMaxAttempts(%d): a command is decided at least once", a.engine.MaxAttempts))
	}
	a.extend()
	a.telemetry = newTelemetry(a.tracerProvider, a.meterProvider)
	a.observeStatus(a.telemetry.meter)
	return a
}

// schema is a projection's WithSchema.
type schema struct {
	projection string
	ddl        string
}

func (a *App) addSchema(projection, ddl string) {
	if ddl != "" {
		a.schemas = append(a.schemas, schema{projection, ddl})
	}
}

// Migrate creates urdr's own tables, then runs the projections' WithSchema in
// the order they were registered, all in one transaction. Tables without a
// projection's WithSchema are the application's to create.
func (a *App) Migrate(ctx context.Context) error {
	return a.engine.Store.Migrate(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for _, s := range a.schemas {
			if _, err := tx.ExecContext(ctx, s.ddl); err != nil {
				return fmt.Errorf("schema of projection %s: %w", s.projection, err)
			}
		}
		return nil
	})
}

// DB is the store's database through database/sql, for the queries.
func (a *App) DB() *sql.DB {
	return a.engine.Store.DB()
}

// Run runs the background projections, the reactors and the scheduled
// commands, and purges expired command ids when a retention is set, until
// ctx ends. Database outages are retried, not returned.
func (a *App) Run(ctx context.Context) {
	a.running.Store(true)
	a.checkPoolSize(ctx)
	var followers []func(context.Context)
	for _, b := range a.background {
		followers = append(followers, b.run)
	}
	for _, r := range a.reactors {
		followers = append(followers, r.runners()...)
	}
	a.engine.Run(ctx, followers...)
}

// checkPoolSize warns when the store's connection pool cannot serve Run:
// listening holds one connection, each background projection one, each
// reactor one plus one for the commands its reactions send, and scheduled
// commands one; requests need more on top.
func (a *App) checkPoolSize(ctx context.Context) {
	sized, ok := a.engine.Store.(interface{ MaxConns() int })
	if !ok {
		return
	}
	need := 2 + len(a.background)
	for _, r := range a.reactors {
		need += 2 * r.partitions
	}
	if have := sized.MaxConns(); have < need+1 {
		slog.WarnContext(ctx, "urdr: the connection pool is too small for Run; it can stall waiting for a connection",
			"max_conns", have, "run_needs", need, "advice", "raise the pool's MaxConns above what Run needs, with room for requests")
	}
}

// register panics once Run has started: what the background work reads
// is registered before it.
func (a *App) register(what string) {
	if a.running.Load() {
		panic("urdr: " + what + " after Run started; register everything before running the App")
	}
}

func (a *App) addProjection(name string) {
	a.register("registering " + name)
	if a.projections[name] {
		panic(fmt.Sprintf("urdr: projection %q is already registered", name))
	}
	a.projections[name] = true
}

// applyInline applies the inline projections of the records' stream types.
func (a *App) applyInline(ctx context.Context, tx *sql.Tx, records []store.Record) error {
	for _, r := range records {
		for _, h := range a.inline[r.Stream.Type] {
			if err := h(ctx, tx, r); err != nil {
				return err
			}
		}
	}
	return nil
}
