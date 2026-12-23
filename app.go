// Package urdr builds distributed CQRS + Event Sourcing applications on
// a Cell. Applications handle typed events and own their read models.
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/engine"
)

// App holds an application's streams, unique namespaces,
// reactors, and relays. Register everything before calling Migrate or Run.
type App struct {
	eventAppender
	cell         Cell
	engine       *engine.Engine
	telemetry    telemetry
	cache        *stateCache
	streams      map[string]protoreflect.OneofDescriptor
	readables    []Readable
	appenders    map[string]eventAppend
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
	overdue        atomic.Int64 // ready entries observed by this scheduler
	life           lifecycle
}

type (
	eventAppender = engine.EventAppender
	eventAppend   = func(ctx context.Context, id string, events []proto.Message) error
)

func (a *App) appendEvents(ctx context.Context, streamType, id string, events []proto.Message) error {
	appendTo, ok := a.appenders[streamType]
	if !ok {
		return fmt.Errorf("the App has no stream type %q", streamType)
	}
	return appendTo(ctx, id, events)
}

// Streams returns the application's stream types in the order they were
// registered, to let an admin server read all of them:
// AdminStreams(app.Streams()...).
func (a *App) Streams() []Readable { return slices.Clone(a.readables) }

func (a *App) requireStream(typ string) {
	if _, ok := a.streams[typ]; !ok {
		panic(fmt.Sprintf("urdr: stream type %q is not registered", typ))
	}
}

// Option configures an App.
type Option func(*App)

// WithMaxAttempts sets how many times a command retries on optimistic
// version conflict before returning Aborted (default 5, minimum 1).
func WithMaxAttempts(n int) Option {
	return func(a *App) { a.engine.MaxAttempts = n }
}

// New binds handlers to cell. The caller owns the cell unless WithCloser is supplied.
func New(cell Cell, opts ...Option) *App {
	a := &App{cell: cell,
		engine:       engine.New(),
		streams:      map[string]protoreflect.OneofDescriptor{},
		appenders:    map[string]eventAppend{},
		commands:     map[string]boundCommand{},
		reactorNames: map[string]bool{},
		uniques:      map[string]bool{},
		cache:        newStateCache(defaultStateCache),
	}
	a.eventAppender = a.appendEvents
	a.initLifecycle()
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

type boundCommand struct {
	msg         protoreflect.MessageType
	streamTypes []string
}

// seed registers the selected subscribers before any worker pulls.
func (a *App) seed(ctx context.Context, start func(context.Context, string, ...attribute.KeyValue) (context.Context, func(error)), reactors []*Reactor) (err error) {
	if len(reactors) == 0 {
		return nil
	}
	names := make([]string, len(reactors))
	for i, r := range reactors {
		names[i] = r.name
	}
	ctx, end := start(ctx, "urdr.seed", attribute.StringSlice("urdr.reactors", names))
	defer func() { end(err) }()

	// Copy positions before raising any version. The other way round, the new
	// release could move a reactor on before its position is copied.
	for _, r := range copyOrder(reactors) {
		if _, err := a.cell.StartSubscriber(ctx, r.startRequest().Build()); err != nil {
			return err
		}
	}
	for _, r := range reactors {
		req := r.startRequest()
		req.HandlerVersion = r.version
		started, err := a.cell.StartSubscriber(ctx, req.Build())
		if err != nil {
			return err
		}
		// A server that does not know versions leaves the field empty.
		if started.GetHandlerVersion() < r.version {
			return connect.NewError(connect.CodeFailedPrecondition, "upgrade the Cell server to support handler versions")
		}
		for _, j := range started.GetRetriedShards() {
			if err := r.recoverRetries(ctx, j); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Reactor) startRequest() v.StartSubscriberRequest_builder {
	req := v.StartSubscriberRequest_builder{Subscriber: r.name}
	switch {
	case r.start.now:
		req.FromNow = &r.start.now
	case r.start.reactor != "":
		req.FromSubscriber = &r.start.reactor
	}
	return req
}

// copyOrder returns the reactors that start from another one and those they
// start from, each after its source. checkStart rules out cycles.
func copyOrder(reactors []*Reactor) []*Reactor {
	byName := map[string]*Reactor{}
	for _, r := range reactors {
		byName[r.name] = r
	}
	var order []*Reactor
	added := map[*Reactor]bool{}
	var add func(*Reactor)
	add = func(r *Reactor) {
		if r == nil || added[r] {
			return
		}
		added[r] = true
		add(byName[r.start.reactor])
		order = append(order, r)
	}
	for _, r := range reactors {
		if r.start.reactor != "" {
			add(r)
		}
	}
	return order
}

// checkStart panics if following the sources from r leads back to r.
func (a *App) checkStart(r *Reactor) {
	for from := r.start.reactor; from != ""; {
		if from == r.name {
			panic(fmt.Sprintf("urdr: reactor %q starts from itself", r.name))
		}
		i := slices.IndexFunc(a.reactors, func(o *Reactor) bool { return o.name == from })
		if i < 0 {
			return
		}
		from = a.reactors[i].start.reactor
	}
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
	if err := a.cell.Migrate(ctx); err != nil {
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
// Without followers it runs none, for a process that leaves the background
// work to others.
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

	a.runRemote(ctx, &c)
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
