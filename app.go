// Package urdr builds distributed CQRS + Event Sourcing applications on
// PostgreSQL: commands decide events from stream state, typed views and
// projections materialize read models, and queries read them. See docs/API.md.
package urdr

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// App holds an application's streams, views, unique namespaces, projections,
// reactors, and relays. Register everything before calling Migrate or Run.
type App struct {
	engine       *engine.Engine
	telemetry    telemetry
	cache        *stateCache
	streams      map[string]protoreflect.OneofDescriptor
	readables    []Readable
	commands     map[string]boundCommand
	projections  map[string]bool
	uniques      map[string]bool
	managedViews []managedView
	inlineViews  []inlineViewRunner
	bgViews      []bgViewRunner
	inlines      []*Inline
	// inlineKeys holds the stream types an inline handler of which asked
	// for an event's key before the event had one.
	inlineKeys sync.Map
	background []*Background
	reactors   []*Reactor
	versioned  []versioned

	extensions     []Extension
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	interceptors   []connect.ServerInterceptor
	starts         []func(context.Context) (func(context.Context) error, error)
	running        atomic.Bool
}

// Streams returns the application's stream types in the order they were
// registered, to let an admin server read all of them:
// AdminStreams(app.Streams()...).
func (a *App) Streams() []Readable { return slices.Clone(a.readables) }

// Option configures an App.
type Option func(*App)

// WithMaxAttempts sets how many times a command retries on optimistic
// version conflict before returning Aborted (default 5, minimum 1).
func WithMaxAttempts(n int) Option {
	return func(a *App) { a.engine.MaxAttempts = n }
}

// WithCommandIDRetention sets how long command deduplication outcomes are
// retained (forever by default).
func WithCommandIDRetention(d time.Duration) Option {
	return func(a *App) { a.engine.Retention = d }
}

// New returns an App backed by store s.
func New(s store.Store, opts ...Option) *App {
	a := &App{
		engine:      engine.New(s),
		streams:     map[string]protoreflect.OneofDescriptor{},
		commands:    map[string]boundCommand{},
		projections: map[string]bool{},
		uniques:     map[string]bool{},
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
	a.engine.Tracer = a.telemetry.tracer
	if a.tracerProvider != nil {
		s.Trace(a.tracerProvider)
	}
	a.observeStatus(a.telemetry.meter)
	return a
}

// Store returns the underlying store.Store (for passing to postgres.Pool
// when running raw SQL queries).
func (a *App) Store() store.Store {
	return a.engine.Store
}

func (a *App) defaultWorkers() int {
	shards := store.DefaultShards
	if a.engine.Store != nil {
		shards = a.engine.Store.Shards()
	}
	return min(shards, 8)
}

type boundCommand struct {
	msg         protoreflect.MessageType
	streamTypes []string
}

type versioned interface {
	projectionTables() *tables
	build(ctx context.Context) error
}

// anyStale reports whether a projection of the application is to be built,
// from the versions recorded for them.
func (a *App) anyStale(ctx context.Context) (bool, error) {
	if len(a.versioned) == 0 {
		return false, nil
	}
	names := make([]string, len(a.versioned))
	for i, p := range a.versioned {
		names[i] = p.projectionTables().name
	}
	recorded, err := a.engine.Store.ProjectionVersions(ctx, names)
	if err != nil {
		return false, err
	}
	for _, p := range a.versioned {
		t := p.projectionTables()
		v, ok := recorded[t.name]
		stale, err := t.staleAt(v, ok)
		if err != nil {
			return false, fmt.Errorf("projection %s: %w", t.name, err)
		}
		if stale {
			return true, nil
		}
	}
	return false, nil
}

// Migrate creates urdr's tables, managed view tables and indexes, seeds new
// reactors, and builds any new or upgraded SQL projections.
func (a *App) Migrate(ctx context.Context) (err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.migrate")
	defer func() { end(err) }()
	if err := a.engine.Store.Migrate(ctx, nil); err != nil {
		return err
	}
	// The versions are read together. Only with a projection to build are
	// they read again in a transaction, under the migration's lease: another
	// process may have built it since.
	build, err := a.anyStale(ctx)
	if err != nil {
		return err
	}
	var stale []versioned
	if build {
		err := a.engine.Store.Migrate(ctx, func(ctx context.Context, tx store.Tx) error {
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
	}
	for _, v := range a.managedViews {
		if err := v.migrate(ctx); err != nil {
			return err
		}
	}
	for _, r := range a.reactors {
		if err := r.seed(ctx, a.telemetry.start); err != nil {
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

// Follower is background work Run executes: a background *View, *Background,
// *Reactor, *Relay, or Schedules.
type Follower interface {
	follower()
}

// Schedules identifies the scheduled command runner in Only and Except.
var Schedules Follower = schedules{}

type schedules struct{}

func (schedules) follower() {}

// RunOption chooses which followers Run executes.
type RunOption func(*runConfig)

type runConfig struct {
	only   map[Follower]bool
	except map[Follower]bool
}

// Only runs only the specified followers (plus request serving and listening).
func Only(followers ...Follower) RunOption {
	return func(c *runConfig) {
		c.only = map[Follower]bool{}
		for _, f := range followers {
			c.only[f] = true
		}
	}
}

// Except runs all followers except those specified.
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

func (c *runConfig) runs(f Follower) bool {
	return (c.only == nil || c.only[f]) && !c.except[f]
}

// Run executes all selected background views, SQL projections, reactors,
// relays, scheduled commands, registry heartbeats, and operator requests
// until ctx ends.
func (a *App) Run(ctx context.Context, opts ...RunOption) {
	a.running.Store(true)
	var c runConfig
	for _, opt := range opts {
		opt(&c)
	}
	followers := []func(context.Context){a.record, func(ctx context.Context) { a.serveRequests(ctx, &c) }}
	for _, v := range a.bgViews {
		if c.runs(v) {
			followers = append(followers, v.run)
		}
	}
	for _, b := range a.background {
		if c.runs(b) {
			followers = append(followers, b.run)
		}
	}
	for _, r := range a.reactors {
		if c.runs(r.asFollower()) {
			followers = append(followers, r.run)
		}
	}
	a.engine.Run(ctx, c.runs(Schedules), followers...)
}

func (a *App) register(what string) {
	if a.running.Load() {
		panic("urdr: " + what + " after Run started; register everything before running the App")
	}
}

func (a *App) addProjection(name string) {
	a.register("registering " + name)
	if strings.Contains(name, "#") || strings.Contains(name, "@") {
		panic(fmt.Sprintf("urdr: the name %q contains a reserved character (# or @)", name))
	}
	if a.projections[name] {
		panic(fmt.Sprintf("urdr: projection %q is already registered", name))
	}
	a.projections[name] = true
}

// hasInlineCallbacks reports whether an inline projection or view handles the
// events of one of the streams: only then does a command on them have to
// call back between its append and COMMIT.
func (a *App) hasInlineCallbacks(streams []store.StreamRef) bool {
	for _, ref := range streams {
		for _, v := range a.inlineViews {
			if v.handles(ref.Type) {
				return true
			}
		}
		for _, p := range a.inlines {
			if len(p.handlers[ref.Type]) > 0 {
				return true
			}
		}
	}
	return false
}

func (a *App) applyInline(ctx context.Context, tx store.Tx, records []store.Record) error {
	if len(records) == 0 {
		return nil
	}
	// The store calls this before the append is confirmed when it can: the
	// records then have no sequences, and a handler that asked for an
	// event's key has to run again once they have.
	var unconfirmed *atomic.Bool
	if records[0].Seq == 0 {
		// Not again for the streams whose handlers asked before.
		for _, r := range records {
			if _, asked := a.inlineKeys.Load(r.Stream.Type); asked {
				return store.ErrUnconfirmed
			}
		}
		unconfirmed = new(atomic.Bool)
		ctx = context.WithValue(ctx, unconfirmedKey{}, unconfirmed)
	}
	err := a.applyInlineTo(ctx, tx, records)
	if unconfirmed != nil && unconfirmed.Load() {
		for _, r := range records {
			a.inlineKeys.Store(r.Stream.Type, struct{}{})
		}
		return store.ErrUnconfirmed
	}
	return err
}

func (a *App) applyInlineTo(ctx context.Context, tx store.Tx, records []store.Record) error {
	for _, v := range a.inlineViews {
		if err := v.applyRecords(ctx, tx, records); err != nil {
			return err
		}
	}
	for _, p := range a.inlines {
		if err := p.apply(ctx, tx, records); err != nil {
			return err
		}
	}
	return nil
}
