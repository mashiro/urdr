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
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/operator"
	"github.com/mashiro/urdr/recovery"
)

// App holds an application's streams, unique namespaces,
// groups, and relays. Register everything before calling Migrate or Run.
type App struct {
	eventAppender
	appAccess
	cell         Cell
	source       string
	engine       *engine.Engine
	telemetry    telemetry
	cache        *stateCache
	cellIdentity atomic.Pointer[v.IdentityResponse]
	streams      map[string]protoreflect.OneofDescriptor
	readables    []Readable
	appenders    map[string]eventAppend
	commands     map[string]boundCommand
	reactorNames map[string]bool
	ledgers      adminsvc.LedgerProbe
	processors   map[string]*handlerNames
	// remotes are the destinations of its Actions.
	remotes map[remoteID]registeredRemote
	uniques map[string]bool
	lists   map[string]*listRows
	// listsUsed is when this App recorded that it uses them.
	listsUsed atomic.Int64
	reactors  []*reactor
	erasers   map[eraserKey]*viewEraser
	ledger    recovery.ErasureLedger
	// emits declare the stream types to the emission contract.
	emits []func() *v.EmissionType
	// eventProblem say what is wrong with the events of a stream type.
	eventProblem []func(*v.EmissionContract, []*v.Process) error
	// claims read what a stream holds under the rules of this release.
	claims  map[string]func(ctx context.Context, id string, namespaces []string) ([]cellatomic.Key, error)
	emitted emissionKnown
	process process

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
// version conflict before returning Aborted (default 5, minimum 1). A command
// that decides on a list (RowsBy) is decided up to four times as often again
// while other processes change the rows.
func WithMaxAttempts(n int) Option {
	return func(a *App) { a.engine.MaxAttempts = n }
}

// WithMaxQueued sets how many commands may wait for one stream in this process
// (default 128, minimum 1). The App runs commands on a stream one after
// another, so that they do not keep overtaking each other. When the queue is
// full, a command fails at once with ResourceExhausted (ReasonOverloaded) and
// is not recorded. The Cell checks every commit against other processes.
func WithMaxQueued(n int) Option {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithMaxQueued(%d): at least one command may wait", n))
	}
	return func(a *App) { a.engine.LimitQueues(n) }
}

// New binds handlers to cell. The caller owns the cell unless WithCloser is supplied.
func New(cell Cell, opts ...Option) *App {
	a := &App{cell: cell, source: cell.PositionInfo().GetSource(),
		engine:       engine.New(),
		streams:      map[string]protoreflect.OneofDescriptor{},
		appenders:    map[string]eventAppend{},
		commands:     map[string]boundCommand{},
		reactorNames: map[string]bool{},
		processors:   map[string]*handlerNames{},
		remotes:      map[remoteID]registeredRemote{},
		uniques:      map[string]bool{},
		lists:        map[string]*listRows{},
		claims:       map[string]func(context.Context, string, []string) ([]cellatomic.Key, error){},
		cache:        newStateCache(defaultStateCache),
		emitted:      emissionKnown{turn: make(chan struct{}, 1)},
		process:      process{id: NewID(), recording: make(chan struct{}, 1), turn: make(chan struct{}, 1)},
	}
	a.eventAppender = a.appendEvents
	a.appAccess = func() operator.App { return appOperator{a} }
	a.initLifecycle()
	for _, opt := range opts {
		opt(a)
	}
	if a.engine.MaxAttempts < 1 {
		panic(fmt.Sprintf("urdr: WithMaxAttempts(%d): a command is decided at least once", a.engine.MaxAttempts))
	}
	a.extend()
	a.telemetry = newTelemetry(a.tracerProvider, a.meterProvider)

	a.ledgers.Work = a.workLedger
	a.ledgers.Skips = a.skipLedger
	a.observeStatus(a.telemetry.meter)
	return a
}

type boundCommand struct {
	msg         protoreflect.MessageType
	streamTypes []string
}

// seedError is why a group could not be registered.
type seedError struct {
	r   *reactor
	err error
}

// seed registers the selected subscribers before any worker pulls. It reports
// the failure that ended the round first, followed by any subscribers still
// waiting for a source. A placed subscriber already has its position.
func (a *App) seed(ctx context.Context, start func(context.Context, string, ...attribute.KeyValue) (context.Context, func(error)), reactors []*reactor, placed map[*reactor]bool) (failed []seedError) {
	if len(reactors) == 0 {
		return nil
	}
	names := make([]string, len(reactors))
	for i, r := range reactors {
		names[i] = r.name
	}
	ctx, end := start(ctx, "urdr.seed", attribute.StringSlice("urdr.reactors", names))
	defer func() {
		if len(failed) > 0 {
			end(failed[0].err)
		} else {
			end(nil)
		}
	}()

	place := func(r *reactor) error {
		if placed[r] {
			return nil
		}
		var err error
		if r.version == 0 {
			err = r.seed(ctx)
		} else {
			if _, err = a.cell.StartSubscriber(ctx, r.startRequest().Build()); err == nil {
				r.setStarting(nil)
			}
		}
		if err == nil {
			placed[r] = true
		}
		return err
	}
	// An Action that waits for a View can start only after it.
	reactors = append(slices.DeleteFunc(slices.Clone(reactors), func(r *reactor) bool { return r.waits != nil }),
		slices.DeleteFunc(slices.Clone(reactors), func(r *reactor) bool { return r.waits == nil })...)
	// Copy positions before raising any version. The other way round, the new
	// release could move a group on before its position is copied.
	waiting := map[*reactor]bool{}
	for _, r := range copyOrder(reactors) {
		if err := place(r); cellstate.WaitsForSource(err) {
			waiting[r] = true
			failed = append(failed, seedError{r, err})
		} else if err != nil {
			return append([]seedError{{r, err}}, failed...)
		}
	}
	if len(failed) > 0 {
		// The process that has the source may itself wait for one of the others.
		for _, r := range reactors {
			if waiting[r] {
				continue
			}
			if err := place(r); err != nil {
				return append([]seedError{{r, err}}, failed...)
			}
		}
		return failed
	}
	for _, r := range reactors {
		if r.version == 0 && placed[r] {
			continue // Its place was all there is.
		}
		if err := r.seed(ctx); err != nil {
			return []seedError{{r, err}}
		}
	}
	return nil
}

func (r *reactor) seed(ctx context.Context) error {
	req := r.startRequest()
	req.HandlerVersion = r.version
	var accepted func(context.Context) error
	if r.bind != nil {
		var err error
		if req.Contract, accepted, err = r.bind(ctx, &req); err != nil {
			return err
		}
	}
	request := req.Build()
	contract, err := cellstate.Registration(request)
	if err != nil {
		return err
	}
	if err := r.loadActionSkips(ctx); err != nil {
		return err
	}
	started, err := r.app.cell.StartSubscriber(ctx, request)
	if err != nil {
		return err
	}
	if err := contract.Registered(started.GetContractId()); err != nil {
		return err
	}
	if accepted != nil {
		if err := accepted(ctx); err != nil {
			return err
		}
	}
	r.contractID.Store(contract.ID)
	// A server that does not know versions leaves the field empty.
	if started.GetHandlerVersion() < r.version {
		return connect.NewError(connect.CodeFailedPrecondition, "upgrade the Cell server to support handler versions")
	}
	r.setAccepted()
	return nil
}

func (r *reactor) startRequest() v.StartSubscriberRequest_builder {
	req := v.StartSubscriberRequest_builder{Subscriber: r.name, Contract: r.contract}
	switch {
	case r.start.now:
		req.FromNow = &r.start.now
	case r.start.reactor != "":
		req.FromSubscriber = &r.start.reactor
		if source := r.app.reactor(r.start.reactor); source != nil {
			req.FromContractId = new(cellstate.ContractID(source.contract))
		}
	}
	return req
}

// copyOrder returns the groups that start from another one and those they
// start from, each after its source. checkStart rules out cycles.
func copyOrder(reactors []*reactor) []*reactor {
	byName := map[string]*reactor{}
	for _, r := range reactors {
		byName[r.name] = r
	}
	var order []*reactor
	added := map[*reactor]bool{}
	var add func(*reactor)
	add = func(r *reactor) {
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
func (a *App) checkStart(r *reactor) {
	if strings.Contains(r.start.reactor, "@") {
		panic(fmt.Sprintf("urdr: group %q cannot start from a tracked View, whose progress belongs to its tables", r.name))
	}
	for from := r.start.reactor; from != ""; {
		if from == r.name {
			panic(fmt.Sprintf("urdr: group %q starts from itself", r.name))
		}
		source := a.reactor(from)
		if source == nil {
			return
		}
		from = source.start.reactor
	}
}

func (a *App) reactor(name string) *reactor {
	if i := slices.IndexFunc(a.reactors, func(r *reactor) bool { return r.name == name }); i >= 0 {
		return a.reactors[i]
	}
	return nil
}

// seedForRun seeds the groups until all of them are ready or ctx ends. It
// leaves out each one that is refused for good, or that stands by. A deployment
// that needs every one of them calls Migrate before starting workers.
func (a *App) seedForRun(ctx context.Context, reactors []*reactor) bool {
	defer func(all []*reactor) {
		for _, r := range all {
			r.setStarting(nil) // Nobody tries any more.
		}
	}(slices.Clone(reactors))
	refused := map[string]bool{}
	placed := map[*reactor]bool{}
	for ctx.Err() == nil {
		failed := a.seed(ctx, a.telemetry.startRoot, reactors, placed)
		if len(failed) == 0 {
			return true
		}
		left := len(reactors)
		for _, f := range failed {
			r, err := f.r, f.err
			// A group that has not started waits for its source. Nobody in this
			// process starts one that is refused.
			if refusedForGood(err) || refused[r.start.reactor] && cellstate.WaitsForSource(err) {
				r.setRefused(err)
				if r.standsBy(err) {
					slog.WarnContext(ctx, "urdr: a group stands by until an operation gives it to this release; see ops.BeginEmissionChange", "reactor", r.name, "err", err)
				} else {
					slog.ErrorContext(ctx, "urdr: not running a group that the Cell refuses; restart after repairing it", "reactor", r.name, "err", err)
				}
				refused[r.name] = true
				reactors = slices.DeleteFunc(reactors, func(o *reactor) bool { return o == r })
				continue
			}
			// A round ends at the first failure, so it says nothing about the others.
			r.setStarting(err)
			slog.WarnContext(ctx, "urdr: seeding groups failed, retrying", "reactor", r.name, "err", err)
		}
		if len(reactors) == left && !engine.Sleep(ctx, time.Second) {
			break
		}
	}
	return false
}

// refusedForGood tells a registration that no retry repairs from one that waits
// for the storage or for another process.
func refusedForGood(err error) bool {
	code := connect.CodeOf(err)
	return cellstate.Incompatible(err) || code == connect.CodeInvalidArgument || code == connect.CodeDataLoss
}

// standsBy tells whether r can start after all, once an operation replaces the
// contract that the Cell has for it, or takes a processing ID from another
// group. The generation of a tracked View never comes back that way.
func (r *reactor) standsBy(err error) bool {
	return r.contract != nil && r.bind == nil && cellstate.Incompatible(err)
}

// standBy waits until the Cell accepts r. It returns false when it never will.
func (r *reactor) standBy(ctx context.Context) bool {
	for engine.Sleep(ctx, emissionRetry) {
		err := r.seed(ctx)
		switch {
		case err == nil:
			slog.InfoContext(ctx, "urdr: the group belongs to this release now", "reactor", r.name)
			return true
		case !refusedForGood(err):
		case r.standsBy(err):
			r.setRefused(err)
		default:
			r.setRefused(err)
			slog.ErrorContext(ctx, "urdr: not running a group that the Cell refuses; restart after repairing it", "reactor", r.name, "err", err)
			return false
		}
	}
	return false
}

// Migrate initializes the event database, seeds new groups and adds what the
// App registers to the emission contract. It logs a warning about what needs an
// operation (ops.BeginEmissionChange), without which the rest of the App works.
func (a *App) Migrate(ctx context.Context) (err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.migrate")
	defer func() { end(err) }()
	if err := a.prepare(ctx); err != nil {
		return undecided(err)
	}
	return undecided(a.extendEmission(ctx))
}

// prepare gives every group its position, except those that an operation
// starts.
func (a *App) prepare(ctx context.Context, except ...*reactor) error {
	if err := a.cell.Migrate(ctx); err != nil {
		return err
	}
	if err := a.checkErased(ctx); err != nil {
		return err
	}
	reactors := slices.DeleteFunc(slices.Clone(a.reactors), func(r *reactor) bool { return slices.Contains(except, r) })
	if failed := a.seed(ctx, a.telemetry.start, reactors, map[*reactor]bool{}); len(failed) > 0 {
		return failed[0].err
	}
	return nil
}

// Follower selects a View, Action, relay or scheduler for Run.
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

// has tells whether Run runs r: it is selected, and not refused.
func (c *runConfig) has(r *reactor) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return c.runs(r.asFollower()) && r.refused == nil
}

// Run executes all selected Views, Actions, relays and scheduled commands, and
// records what the application registers, until ctx ends or Close is called.
// After Close it returns at once.
func (a *App) Run(ctx context.Context, opts ...RunOption) {
	a.running.Store(true)
	ctx, done, ok := a.enter(ctx)
	if !ok {
		return
	}
	defer done()
	var present sync.WaitGroup
	defer present.Wait()
	present.Go(func() { a.stayPresent(ctx) })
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
	a.emitted.latest.Store(nil)
}

// checkFollowerName panics for a name that urdr could build itself.
func checkFollowerName(name string) {
	if strings.ContainsAny(name, "#@") {
		panic(fmt.Sprintf("urdr: the name %q contains a reserved character (# or @)", name))
	}
}

func (a *App) addReactor(name string) {
	a.register("registering " + name)
	if a.reactorNames[name] {
		panic(fmt.Sprintf("urdr: group %q is already registered", name))
	}
	a.reactorNames[name] = true
}
