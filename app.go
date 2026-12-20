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

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// App holds an application's streams, unique namespaces,
// reactors, and relays. Register everything before calling Migrate or Run.
type App struct {
	remote       *remoteClient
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
	life           lifecycle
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
	a.initLifecycle()
	for _, opt := range opts {
		opt(a)
	}
	if a.engine.MaxAttempts < 1 {
		panic(fmt.Sprintf("urdr: WithMaxAttempts(%d): a command is decided at least once", a.engine.MaxAttempts))
	}
	a.extend()
	a.telemetry = newTelemetry(a.tracerProvider, a.meterProvider)
	a.engine.Tracer = a.telemetry.tracer
	if a.tracerProvider != nil && s != nil {
		s.Trace(a.tracerProvider)
	}
	if a.remote == nil || a.remote.status != nil {
		a.observeStatus(a.telemetry.meter)
	}
	return a
}

func (a *App) defaultWorkers() int {
	if a.remote != nil {
		return 1
	}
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
func (a *App) seed(ctx context.Context, db store.Store, start func(context.Context, string, ...attribute.KeyValue) (context.Context, func(error)), reactors []*Reactor) (err error) {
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
	if a.remote != nil {
		for _, r := range reactors {
			if _, err := a.remote.cell.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: r.name, FromNow: r.newEventsOnly}.Build()); err != nil {
				return err
			}
		}
		return nil
	}
	if err := db.Seed(ctx, newEventsOnly); err != nil {
		return fmt.Errorf("seeding reactors: %w", err)
	}
	return nil
}

// seeding seeds the reactors a Run runs, once and together, before the
// first of them follows.
type seeding struct {
	app      *App
	db       store.Store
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
		err := s.app.seed(ctx, s.db, s.app.telemetry.startRoot, s.reactors)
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
	if a.remote != nil {
		if a.remote.cell != nil {
			if err := a.remote.cell.Migrate(ctx); err != nil {
				return err
			}
			return a.seed(ctx, nil, a.telemetry.start, a.reactors)
		}
		return nil
	}
	ctx, end := a.telemetry.start(ctx, "urdr.migrate")
	defer func() { end(err) }()
	db := a.engine.Store
	if err := db.Migrate(ctx, nil); err != nil {
		return err
	}
	return a.seed(ctx, db, a.telemetry.start, a.reactors)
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
// until ctx ends or Close is called. After Close it returns at once.
func (a *App) Run(ctx context.Context, opts ...RunOption) {
	a.running.Store(true)
	ctx, done, ok := a.enter(ctx)
	if !ok {
		return
	}
	defer done()
	var c runConfig
	for _, opt := range opts {
		opt(&c)
	}
	if a.remote != nil {
		a.runRemote(ctx, &c)
		return
	}
	e := a.engine
	followers := []func(context.Context){
		func(ctx context.Context) { a.record(ctx, e.Store) },
		func(ctx context.Context) { a.serveRequests(ctx, &c, e) },
	}
	seeds := &seeding{app: a, db: e.Store}
	for _, r := range a.reactors {
		if c.runs(r.asFollower()) {
			seeds.reactors = append(seeds.reactors, r)
			followers = append(followers, func(ctx context.Context) {
				if seeds.once(ctx) {
					r.run(ctx, "", e)
				}
			})
		}
	}
	e.Run(ctx, c.runs(Schedules), followers...)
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

func (a *App) singleStore(feature string) {
	if a.remote != nil {
		panic("urdr: " + feature + " requires a single store")
	}
}

func singleStoreError() error {
	return connect.NewError(connect.CodeFailedPrecondition, "operation requires a single store")
}
