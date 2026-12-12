// Package urdr builds distributed CQRS + Event Sourcing applications on
// PostgreSQL. Applications handle typed events and own their read models.
package urdr

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// App holds an application's streams, unique namespaces,
// reactors, and relays. Register everything before calling Migrate or Run.
type App struct {
	engine       *engine.Engine
	telemetry    telemetry
	cache        *stateCache
	streams      map[string]protoreflect.OneofDescriptor
	readables    []Readable
	commands     map[string]boundCommand
	reactorNames map[string]bool
	uniques      map[string]bool
	reactors     []*Reactor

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
		engine:       engine.New(s),
		streams:      map[string]protoreflect.OneofDescriptor{},
		commands:     map[string]boundCommand{},
		reactorNames: map[string]bool{},
		uniques:      map[string]bool{},
		cache:        newStateCache(defaultStateCache),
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

// database call for them all, in a span start begins.
func (a *App) seed(ctx context.Context, start func(context.Context, string, ...attribute.KeyValue) (context.Context, func(error)), reactors []*Reactor) (err error) {
	if len(reactors) == 0 {
		return nil
	}
	names := make([]string, len(reactors))
	newEventsOnly := make(map[string]bool, len(reactors))
	for i, r := range reactors {
		names[i] = r.name
		newEventsOnly[r.name] = r.newEventsOnly
	}
	ctx, end := start(ctx, "urdr.seed", attribute.StringSlice("urdr.reactors", names))
	defer func() { end(err) }()
	if err := a.engine.Store.Seed(ctx, newEventsOnly); err != nil {
		return fmt.Errorf("seeding reactors: %w", err)
	}
	return nil
}

// seeding seeds the reactors a Run runs, once and together, before the
// first of them follows.
type seeding struct {
	app      *App
	reactors []*Reactor
	mu       sync.Mutex
	done     bool
}

// once reports whether the reactors are seeded; it tries until they are or
// ctx ends.
func (s *seeding) once(ctx context.Context) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for !s.done {
		if ctx.Err() != nil {
			return false
		}
		err := s.app.seed(ctx, s.app.telemetry.startRoot, s.reactors)
		if err == nil {
			s.done = true
			break
		}
		slog.WarnContext(ctx, "urdr: seeding reactors failed; retrying", "err", err)
		if !engine.Sleep(ctx, time.Second) {
			return false
		}
	}
	return true
}

// Migrate initializes the event database and seeds new reactors.
func (a *App) Migrate(ctx context.Context) (err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.migrate")
	defer func() { end(err) }()
	if err := a.engine.Store.Migrate(ctx, nil); err != nil {
		return err
	}
	return a.seed(ctx, a.telemetry.start, a.reactors)
}

// Follower selects a reactor, relay or scheduler for Run.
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

// Run executes all selected reactors,
// relays, scheduled commands, registry heartbeats, and operator requests
// until ctx ends.
func (a *App) Run(ctx context.Context, opts ...RunOption) {
	a.running.Store(true)
	var c runConfig
	for _, opt := range opts {
		opt(&c)
	}
	followers := []func(context.Context){a.record, func(ctx context.Context) { a.serveRequests(ctx, &c) }}
	seeds := &seeding{app: a}
	for _, r := range a.reactors {
		if c.runs(r.asFollower()) {
			seeds.reactors = append(seeds.reactors, r)
			followers = append(followers, func(ctx context.Context) {
				if seeds.once(ctx) {
					r.run(ctx)
				}
			})
		}
	}
	a.engine.Run(ctx, c.runs(Schedules), followers...)
}

func (a *App) register(what string) {
	if a.running.Load() {
		panic("urdr: " + what + " after Run started; register everything before running the App")
	}
}

func (a *App) addReactor(name string) {
	a.register("registering " + name)
	if strings.Contains(name, "#") || strings.Contains(name, "@") {
		panic(fmt.Sprintf("urdr: the name %q contains a reserved character (# or @)", name))
	}
	if a.reactorNames[name] {
		panic(fmt.Sprintf("urdr: reactor %q is already registered", name))
	}
	a.reactorNames[name] = true
}
