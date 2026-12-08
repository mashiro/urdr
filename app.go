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
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// App holds an application's streams and projections. Register them before
// calling Run and serving requests.
type App struct {
	engine    *engine.Engine
	telemetry telemetry
	// cache keeps streams' events for commands (WithStateCache); nil
	// keeps none.
	cache *stateCache
	// streams are the stream types' event unions' oneofs, by name.
	streams map[string]protoreflect.OneofDescriptor
	// commands are the commands bound, by their messages' full names.
	commands    map[string]boundCommand
	projections map[string]bool
	inlines     []*Inline
	background  []*Background
	reactors    []*Reactor
	// versioned are the projections with WithSchema or WithVersion, in
	// the order they were registered.
	versioned []versioned

	extensions []Extension
	// What the extensions set: the providers, the interceptors around
	// the RPCs, and what runs when they start.
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	interceptors   []connect.ServerInterceptor
	starts         []func(context.Context) (func(context.Context) error, error)
	// running is set once Run starts.
	running atomic.Bool
	// Pre-bound method values for inline(), avoiding per-command allocations.
	queueInlineFn func(context.Context, []store.Record) ([]store.Statement, error)
	applyInlineFn func(context.Context, *sql.Tx, []store.Record) error
}

// Option configures an App.
type Option func(*App)

// WithMaxAttempts sets how many times a command is decided before losing
// the race for its stream is reported as Aborted (5 by default, at least 1).
// A decision made again because the events the App kept were stale
// (WithStateCache) does not count.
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
		streams:     map[string]protoreflect.OneofDescriptor{},
		commands:    map[string]boundCommand{},
		projections: map[string]bool{},
		cache:       newStateCache(defaultStateCache),
	}
	for _, opt := range opts {
		opt(a)
	}
	if a.engine.MaxAttempts < 1 {
		panic(fmt.Sprintf("urdr: WithMaxAttempts(%d): a command is decided at least once", a.engine.MaxAttempts))
	}
	a.extend()
	a.telemetry = newTelemetry(a.tracerProvider, a.meterProvider)
	// The background work's spans go where the App's do: the engine's,
	// and the adapter's.
	a.engine.Tracer = a.telemetry.tracer
	if a.tracerProvider != nil {
		s.Trace(a.tracerProvider)
	}
	a.queueInlineFn = a.queueInline
	a.applyInlineFn = a.applyInline
	a.observeStatus(a.telemetry.meter)
	return a
}

// boundCommand is a command bound: its message type and the types of the
// streams it acts on.
type boundCommand struct {
	msg         protoreflect.MessageType
	streamTypes []string
}

// versioned is a projection whose tables' version is recorded.
type versioned interface {
	projectionTables() *tables
	// build creates the tables in this process's version and applies
	// every event to them, unless another process did meanwhile.
	build(ctx context.Context) error
}

// Migrate creates urdr's own tables, then the tables of the projections
// that are new or whose WithVersion was raised, in the order they were
// registered: it drops and creates them (WithSchema), or empties them
// (WithReset), and applies every event to them, an inline projection's in
// Migrate, a background one's from Run. It fails, before building any,
// when the database holds a later version of a projection's tables than
// the application, or the same version with another WithSchema. Tables
// without a projection's WithSchema are the application's to create.
//
// Once urdr's tables are there, and before it builds any projection's,
// it decides where each reactor and relay registered starts that
// nothing is recorded for: at the first event, or with WithNewEventsOnly
// after the last one, so that a new reactor's place is decided before
// the application stores an event. A reactor or relay that something is
// recorded for it leaves as it is, also one registered with other
// partitions than the ones recorded: the processes of the deployment
// before may still run it under those, and the first Run that runs it
// with the new ones moves it (WithPartitions).
func (a *App) Migrate(ctx context.Context) (err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.migrate")
	defer func() { end(err) }()
	var stale []versioned
	err = a.engine.Store.Migrate(ctx, func(ctx context.Context, tx *sql.Tx) error {
		stale = stale[:0]
		for _, p := range a.versioned {
			ok, err := p.projectionTables().stale(ctx, tx)
			if err != nil {
				return fmt.Errorf("projection %s: %w", p.projectionTables().name, err)
			}
			if ok {
				stale = append(stale, p)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, r := range a.reactors {
		if err := r.seed(ctx, a.telemetry.start, a.engine.Store.SeedNew); err != nil {
			return fmt.Errorf("%s %s: %w", r.kind(), r.name, err)
		}
	}
	for _, p := range stale {
		if err := p.build(ctx); err != nil && !errors.Is(err, errBuilt) {
			return fmt.Errorf("projection %s: %w", p.projectionTables().name, err)
		}
	}
	return nil
}

// DB is the store's database through database/sql, for the queries.
func (a *App) DB() *sql.DB {
	return a.engine.Store.DB()
}

// Follower is background work Run runs: a *Background, a *Reactor, a
// *Relay, or Schedules.
type Follower interface {
	follower()
}

// Schedules stands for the scheduled commands in Only and Except.
var Schedules Follower = schedules{}

type schedules struct{}

func (schedules) follower() {}

// RunOption chooses what Run runs.
type RunOption func(*runConfig)

type runConfig struct {
	only   map[Follower]bool
	except map[Follower]bool
}

// Only makes Run run the followers alone: the named background
// projections, reactors and relays, and the scheduled commands when
// Schedules is among them. With none, Run runs nothing but still serves what the
// requests wait for (Await). What a process does not run, another may:
// positions are the database's.
func Only(followers ...Follower) RunOption {
	return func(c *runConfig) {
		c.only = map[Follower]bool{}
		for _, f := range followers {
			c.only[f] = true
		}
	}
}

// Except makes Run run everything but the followers.
func Except(followers ...Follower) RunOption {
	return func(c *runConfig) {
		if c.except == nil {
			c.except = map[Follower]bool{}
		}
		for _, f := range followers {
			c.except[f] = true
		}
	}
}

// runs reports whether the configuration runs the follower.
func (c *runConfig) runs(f Follower) bool {
	return (c.only == nil || c.only[f]) && !c.except[f]
}

// Run runs the background projections, the reactors, the relays and the
// scheduled commands (all of them, or what Only and Except say, so that a
// process serving requests and one doing the background work can be
// separate), and purges expired command ids when a retention is set, until ctx ends.
// When it starts, and every ten minutes while it runs, it records what the
// App registered in the database, for a console reading the database
// alone. It runs the operators' requests
// (AdminService's rebuilds and retries) for every inline projection and
// for the background projections and reactors it runs, one at a time,
// and purges old finished ones. Database outages are retried, not
// returned.
func (a *App) Run(ctx context.Context, opts ...RunOption) {
	a.running.Store(true)
	var c runConfig
	for _, opt := range opts {
		opt(&c)
	}
	a.checkPoolSize(ctx, &c)
	followers := []func(context.Context){a.record, func(ctx context.Context) { a.serveRequests(ctx, &c) }}
	for _, b := range a.background {
		if c.runs(b) {
			followers = append(followers, b.run)
		}
	}
	for _, r := range a.reactors {
		if c.runs(r.asFollower()) {
			followers = append(followers, r.runners()...)
		}
	}
	a.engine.Run(ctx, c.runs(Schedules), followers...)
}

// checkPoolSize warns when the store's connection pool cannot serve Run:
// listening holds one connection, running a request one and extending its
// claim another, each background projection one, each reactor one plus
// one for the commands its reactions send, each relay one, and scheduled
// commands one; requests need more on top.
func (a *App) checkPoolSize(ctx context.Context, c *runConfig) {
	sized, ok := a.engine.Store.(interface{ MaxConns() int })
	if !ok {
		return
	}
	need := 3
	if c.runs(Schedules) {
		need++
	}
	for _, b := range a.background {
		if c.runs(b) {
			need++
		}
	}
	for _, r := range a.reactors {
		switch {
		case !c.runs(r.asFollower()):
		case r.relay != nil:
			need += r.partitions
		default:
			need += 2 * r.partitions
		}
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

// addProjection registers the name of a projection, a reactor or a
// relay, which share their names. It panics on a name another has, and on
// one that holds a #: a reactor's partitions record under its name
// followed by "#", so such a name could be taken for a partition of the
// reactor named by what is before the #.
func (a *App) addProjection(name string) {
	a.register("registering " + name)
	if strings.Contains(name, "#") {
		panic(fmt.Sprintf("urdr: the name %q holds a #, which the names of a reactor's partitions use", name))
	}
	if a.projections[name] {
		panic(fmt.Sprintf("urdr: projection %q is already registered", name))
	}
	a.projections[name] = true
}

// inline is what a command on the streams runs for the inline
// projections: their queued statements, when every handler of the
// streams' types queues them, so that the store may send them with the
// events; otherwise every handler in the transaction.
func (a *App) inline(streams []store.StreamRef) store.Inline {
	if len(a.inlines) == 0 {
		return store.Inline{}
	}
	for _, p := range a.inlines {
		for _, s := range streams {
			if !p.handlers.queued(s.Type) {
				return store.Inline{Tx: a.applyInlineFn}
			}
		}
	}
	return store.Inline{Queue: a.queueInlineFn}
}

// queueInline returns the statements of the inline projections of the
// records' stream types, one projection's after another in the order
// they were registered.
func (a *App) queueInline(ctx context.Context, records []store.Record) ([]store.Statement, error) {
	if len(records) == 0 {
		return nil, nil
	}
	w := Writes{stmts: make([]store.Statement, 0, len(records))}
	for _, p := range a.inlines {
		if err := p.queue(ctx, &w, records); err != nil {
			return nil, err
		}
	}
	return w.stmts, nil
}

// applyInline applies the inline projections of the records' stream
// types, one after another in the order they were registered.
func (a *App) applyInline(ctx context.Context, tx *sql.Tx, records []store.Record) error {
	if len(records) == 0 {
		return nil
	}
	for _, p := range a.inlines {
		if err := p.apply(ctx, tx, records); err != nil {
			return err
		}
	}
	return nil
}
