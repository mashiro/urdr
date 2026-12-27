package urdr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

type reactionStream interface{ streamType() string }
type reactionRunner = engine.ReactionRunner[reactionStream]

// reactor is what a View, an Action and a Relay have in common: named handlers
// that get the events of every shard of a Cell and keep a position in each.
type reactor struct {
	reactionRunner
	retries  cellstate.Retries
	app      *App
	name     string
	handlers map[string][]reactionHandler
	// takes tells, for each handler of a stream type, the cases of the
	// type's events it takes; nil for every case.
	takes map[string][]func() []string
	// waits holds, for each stream type, the handlers that wait for Views.
	waits       map[string][]handlerWait
	workers     int
	destination *Destination
	// Keep splitting a rejected batch across rate windows, even if the
	// worker could not try the first event before returning the grant.
	split       sync.Map // shard -> true
	giveUpAfter time.Duration
	maxParked   int
	maxRetries  int
	maxBackoff  time.Duration
	start       StartPosition
	version     uint64
	// knows are the events for which something in the group has waited and that this
	// process knows. The Cell gives it what waits for them.
	knows eventNames
	// superseded is what the last pull learned about version.
	superseded    atomic.Bool
	relay         *Relay
	owner         Follower
	contract      *v.GroupContract
	contractID    atomic.Value
	actionLedger  recovery.ActionSkipLedger
	skipIdentity  func(context.Context) (string, error)
	workLedger    recovery.WorkLedger
	restoredSkips atomic.Pointer[skipIndex]
	batch         func(context.Context, []store.Record) (int, error)
	// bind returns the contract to register, once the application's database
	// has the generation it names, and what to do when the Cell has accepted it.
	// It is nil when contract is complete.
	bind func(context.Context, *v.StartSubscriberRequest_builder) (contract *v.GroupContract, accepted func(context.Context) error, err error)
	// required makes the handlers of a group part of the emission contract.
	required bool

	mu   sync.Mutex
	errs map[errKey]*reactionErr
	// refused is why this process gives the group no events.
	refused error
	// starting is why Run could not start the group yet.
	starting error
}

// GroupOption configures a View, an Action or a Relay.
type GroupOption func(*reactor)

type workerShard struct {
	source string
	shard  int
}

// WithWorkers sets the number of concurrent Pull loops per group or relay in this App (default
// one).
func WithWorkers(n int) GroupOption {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithWorkers(%d) must be >= 1", n))
	}
	return func(r *reactor) { r.workers = n }
}

// WithGiveUpAfter makes a Relay give up on an event after failing for d, and
// an Action on an event whose handlers there are all optional. It records that
// with the last error, as ops.SkipFailed does. Without it, the event is retried
// until it succeeds or is skipped, and the later events of its stream wait.
// The time counts from the start again after a failure with a step that this
// release cannot read, because another one recorded it with another type.
func WithGiveUpAfter(d time.Duration) GroupOption {
	if d <= 0 {
		panic(fmt.Sprintf("urdr: WithGiveUpAfter(%v): give up after a positive duration", d))
	}
	return func(r *reactor) { r.giveUpAfter = d }
}

// defaultMaxParked is for the few streams with an odd event. An outage or a bug
// fails most streams, so a small bound soon stops the shard and keeps the
// handler from being called for all of them.
const defaultMaxParked = 16

// UnlimitedRetries makes WithMaxRetries retry an event until it succeeds or is
// skipped.
const UnlimitedRetries = -1

// WithMaxParked bounds the streams that wait on each shard for a failed event
// of theirs (default 16). While a stream waits, the shard goes on with its
// other streams. At the bound, the shard waits at the next failing
// event of another stream. A stream that waits for a process of a later release does
// not count. With 0 every event that cannot be handled makes its shard wait.
func WithMaxParked(n int) GroupOption {
	if n < 0 || n > math.MaxInt32 {
		panic(fmt.Sprintf("urdr: WithMaxParked(%d) must be >= 0", n))
	}
	return func(r *reactor) { r.maxParked = n }
}

// WithMaxRetries sets how often a failing event is retried before its stream
// waits for an operator (default UnlimitedRetries). ops.SkipFailed goes on after
// the event. Resume after Pause, or a higher WithHandlerVersion, retries all
// waiting streams. An event at which the shard itself waits is always retried.
// The count starts again after a failure with a step that this release cannot
// read, because another one recorded it with another type.
// It excludes WithGiveUpAfter, which ends the retries by skipping the event.
func WithMaxRetries(n int) GroupOption {
	if n < UnlimitedRetries || n > math.MaxInt32 {
		panic(fmt.Sprintf("urdr: WithMaxRetries(%d) must be >= 0 or UnlimitedRetries", n))
	}
	return func(r *reactor) { r.maxRetries = n }
}

// WithMaxBackoff bounds the wait before a failing event is retried (default
// 30 seconds). The first wait is 100 milliseconds and each further failure
// doubles it. Up to a fifth more is added at random.
func WithMaxBackoff(d time.Duration) GroupOption {
	if d < time.Millisecond {
		panic(fmt.Sprintf("urdr: WithMaxBackoff(%v) must be at least a millisecond", d))
	}
	return func(r *reactor) { r.maxBackoff = d }
}

// StartPosition is where a group or relay that has never run starts:
// FromBeginning, FromNow or, for a relay, FromRelay.
type StartPosition struct {
	now     bool
	reactor string
}

// FromBeginning starts at the first event of each shard, the default.
func FromBeginning() StartPosition { return StartPosition{} }

// FromNow starts after the events stored when Migrate or Run first starts
// the group or relay.
func FromNow() StartPosition { return StartPosition{now: true} }

// FromRelay starts a relay after the events the named one has acknowledged on
// each shard. The new relay misses nothing, and can repeat what the other one is
// publishing at that moment or publishes until its old release stops. Views and
// Actions hand their work over with ops.BeginEmissionChange instead.
//
// Migrate fails with FailedPrecondition when the named relay has never
// started and there are events: the new one would publish all of them. The same
// happens when this App registers the name with another contract than the Cell.
func FromRelay(name string) StartPosition {
	if name == "" {
		panic("urdr: FromRelay needs the name of a relay")
	}
	return StartPosition{reactor: name}
}

// WithStart chooses where a new group or relay starts. It changes nothing for a
// name that has started before.
func WithStart(p StartPosition) GroupOption {
	return func(r *reactor) { r.start = p }
}

// WithHandlerVersion fixes a View or Action's code revision in its contract.
// Changing it prevents that worker from starting on the same group.
//
// For a Relay, it numbers what the relay publishes, from 1. Raise it when a
// release changes that under the same name. Once Migrate or Run of the new
// release has started version n, processes registering a lower version receive
// no more events and cannot acknowledge those they hold. Unacknowledged events
// are delivered again to the new release. Events acknowledged before stay
// passed. Rolling back needs ops.SetHandlerVersion or "urdr handler-version".
// Without the option the version is 0.
func WithHandlerVersion(n int) GroupOption {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithHandlerVersion(%d) must be >= 1", n))
	}
	return func(r *reactor) { r.version = uint64(n) }
}

// eventNames is a set of names of a cellatomic.EventNeed.
type eventNames struct {
	mu    sync.Mutex
	names []string // Sorted, and replaced as a whole.
	// dropped are the ones that the process could not handle under this version of the
	// emission contract.
	dropped map[string]bool
	version uint64
}

func (s *eventNames) all() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.names
}

// under goes on with a version of the emission contract. What the process can handle may
// be different then.
func (s *eventNames) under(version uint64) {
	if version > s.version {
		s.version, s.dropped = version, nil
	}
}

// drop takes a name out for as long as the contract stays the same. The process said that
// it can handle what waits for the event, and it could not. Without this, it would get
// that again at once, and nothing else.
func (s *eventNames) drop(name string, version uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.under(version); version < s.version {
		return
	}
	if s.dropped == nil {
		s.dropped = map[string]bool{}
	}
	s.dropped[name] = true
	s.names = slices.DeleteFunc(slices.Clone(s.names), func(n string) bool { return n == name })
}

// learn adds the name of what the process has just handled, also when it was dropped.
func (s *eventNames) learn(name string, version uint64) {
	s.mu.Lock()
	if s.under(version); version == s.version {
		delete(s.dropped, name)
	}
	s.mu.Unlock()
	s.add([]string{name}, version)
}

// add returns whether one of the names is new. The process judges them by this version of
// the contract.
func (s *eventNames) add(names []string, version uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.under(version); version < s.version {
		return false
	}
	names = slices.DeleteFunc(slices.Clone(names), func(n string) bool { return s.dropped[n] })
	next := slices.Concat(s.names, names)
	slices.Sort(next)
	next = slices.Compact(next)
	grown := len(next) > len(s.names)
	s.names = next
	return grown
}

const giveUpActor = cellstate.GiveUpActor

type reactionHandler func(ctx context.Context, r store.Record, c *cause) error

func (*reactor) follower() {}

func newReactor(app *App, name string, opts ...GroupOption) *reactor {
	app.addReactor(name)
	r := &reactor{
		app:        app,
		name:       name,
		handlers:   map[string][]reactionHandler{},
		workers:    1,
		maxParked:  defaultMaxParked,
		maxRetries: UnlimitedRetries,
		maxBackoff: cellstate.DefaultMaxBackoff,
		errs:       map[errKey]*reactionErr{},
	}
	r.reactionRunner = r.runEvent
	for _, opt := range opts {
		opt(r)
	}
	if r.giveUpAfter > 0 && r.maxRetries != UnlimitedRetries {
		panic(fmt.Sprintf("urdr: group %q ends its retries with both WithGiveUpAfter and WithMaxRetries", name))
	}

	app.checkStart(r)
	app.reactors = append(app.reactors, r)
	return r
}

// reaction is an event passed to a handler.
type reaction[E proto.Message] struct {
	Envelope[E]
	c *cause
}

// cause is one run of an event's handlers.
type cause struct {
	eventRecord store.Record
	origin      store.Origin
	work        work
	timers      []engine.TimerChange
	skipped     string
	app         *App

	mu   sync.Mutex
	sent map[string]bool
	// unreadStep is set when a step was recorded in a form that this release
	// cannot read. It holds whatever error the handler returned.
	unreadStep bool
	// started are the effects whose first attempt a RemoteCommand made in this run.
	started []string

	// effects is set in a test without a Cell (urdrtest.React).
	effects engine.ReactionEffects
}

// once reports whether the handlers have not sent key before in this run.
func (c *cause) once(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sent[key] {
		return false
	}
	if c.sent == nil {
		c.sent = map[string]bool{}
	}
	c.sent[key] = true
	return true
}

// starts notes an effect that no earlier run has sent.
func (c *cause) starts(effect string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.started = append(c.started, effect)
}

// forget lets the handlers send key again in this run, after an error.
func (c *cause) forget(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.sent, key)
}

// react registers a handler for the events of the cases named, or of every case
// when cases is nil. fn runs at least once per event.
func react[S State[S, E], E proto.Message](r *reactor, stream *Stream[S, E], cases []string, fn func(ctx context.Context, r reaction[E]) error) {
	if r.batch != nil {
		panic("urdr: a batch observer needs its own group")
	}
	r.app.register("adding a handler to " + r.name)
	r.addHandler(stream.typ, func() []string {
		// An upcaster may give a stored event another case.
		if stream.upcast != nil {
			return nil
		}
		return cases
	}, func(ctx context.Context, rec store.Record, c *cause) error {
		e, err := stream.decode(rec)
		if err != nil {
			return err
		}
		return fn(ctx, reaction[E]{Envelope: envelope(rec, e), c: c})
	})
}

func (r *reactor) addHandler(typ string, takes func() []string, fn reactionHandler) {
	if r.takes == nil {
		r.takes = map[string][]func() []string{}
	}
	r.takes[typ] = append(r.takes[typ], takes)
	r.handlers[typ] = append(r.handlers[typ], fn)
}

// stateAfter returns the state after the event reacted to. In a test without a
// store it is built from the events the test gives.
func (s *Stream[S, E]) stateAfter(ctx context.Context, a ActionContext) (S, error) {
	if a.c.effects == nil {
		state, _, err := s.StateAt(ctx, a.ID, a.Version)
		return state, err
	}
	var state S
	for _, data := range slices.Concat(a.c.effects.History(), [][]byte{a.c.eventRecord.Data}) {
		e, err := s.decode(store.Record{Stream: s.ref(a.ID), Data: data})
		if err != nil {
			return state, err
		}
		state = state.Apply(e)
	}
	return state, nil
}

// returnsFor reports whether get returns a message for the event; ok is
// false when it panics, as a function may that expects more of an event
// than a case's empty message.
func returnsFor[E, V proto.Message](get func(E) V, e E) (returns, ok bool) {
	defer func() {
		if recover() != nil {
			returns, ok = false, false
		}
	}()
	return get(e).ProtoReflect().IsValid(), true
}

// Skip marks the error of a handler registered WithOptionalProcessing as final:
// the event counts as handled by it, without a record in the database. A
// handler that has to find the event later stores that itself. As after a
// success, the event is handled again if the process stops, or loses its grant,
// before the group's progress is stored, or if another handler of the event
// fails. In any other handler of a View or an Action, Skip is an error like
// others and the event is retried.
func Skip(err error) error {
	return skipError{err}
}

type skipError struct{ err error }

func (e skipError) Error() string { return e.err.Error() }
func (e skipError) Unwrap() error { return e.err }

// pageLimit bounds the size of a page. Zero uses the default of the Cell.
func pageLimit(limit int) uint32 { return uint32(min(max(0, limit), 1000)) }

// ListParked implements operator.Group.
func (r *reactor) ListParked(ctx context.Context, after string, limit int) (*v.ListParkedResponse, error) {
	page, err := r.app.cell.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: r.name, After: after, Limit: pageLimit(limit)}.Build())
	return page, undecided(err)
}

// SkipFailed gives up on the failed event at position, or on that of the first
// failing shard if empty. The group never handles the event again.
func (r *reactor) SkipFailed(ctx context.Context, position string) (err error) {
	return r.skipCell(ctx, position)
}

// Pause pauses the group across all processes and shards.
func (r *reactor) Pause(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.pause "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()

	return r.pauseRemote(ctx, true)
}

// Resume resumes a paused group.
func (r *reactor) Resume(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.resume "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()

	return r.pauseRemote(ctx, false)
}

// SetHandlerVersion implements operator.Group.
func (r *reactor) SetHandlerVersion(ctx context.Context, n int) error {
	if n < 0 {
		return connect.NewError(connect.CodeInvalidArgument, "handler version must not be negative")
	}
	return r.setHandlerVersion(ctx, uint64(n))
}

func (r *reactor) setHandlerVersion(ctx context.Context, version uint64) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.handler_version "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()

	_, err = r.app.cell.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: r.name, HandlerVersion: version, Actor: ActorFrom(ctx)}.Build())
	return undecided(err)
}

// Err returns any error currently being retried by r in this process, also while
// Run tries to start it. If r gets no events here, because the Cell refuses its
// registration or the emission contract upcasts them in another way than this
// release, Err returns that until it is over. Err is about this process alone:
// ops.ReadStatus tells what the Cell knows, and another release may be running r.
func (r *reactor) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	errs := make([]error, 0, len(r.errs)+2)
	errs = append(errs, r.refused, r.starting)
	for _, err := range r.errs {
		errs = append(errs, err.err)
	}
	return errors.Join(errs...)
}

// Await waits until the group has handled every event of the command that
// returned token: its reaction returned, or the event was skipped or given up
// on. While a reaction keeps failing or the group is paused, Await waits
// until ctx ends. A command from before the group started is OutOfRange,
// because the group never gets its events. A handler that answers after a
// step of a process awaits the group with the token of its command; what the
// reaction did is then there to read.
func (r *reactor) Await(ctx context.Context, token string) error {
	return awaitFollower(ctx, r.app, r.name, token)
}

func (r *reactor) asFollower() Follower {
	if r.owner != nil {
		return r.owner
	}
	if r.relay != nil {
		return r.relay
	}
	return r
}

func (r *reactor) kind() string {
	if r.relay != nil {
		return "relay"
	}
	return "reactor"
}

// errKey is where an error of this process shows: one per stream.
type errKey struct {
	workerShard
	stream store.StreamRef
}

// reactionErr is what the last attempt on an event in this process failed with.
type reactionErr struct {
	err error
	// position is the event. Another process may handle it, so this one asks
	// the Cell now and then.
	position string
	asked    time.Time
}

func errKeyOf(rec store.Record) errKey {
	return errKey{workerShard{rec.Source, rec.Shard}, rec.Stream}
}

// setRefused returns whether the group was not refused before.
func (r *reactor) setRefused(err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	first := r.refused == nil
	r.refused, r.starting = err, nil
	return first
}

// refusal returns why this process gives r no events, or nil.
func (r *reactor) refusal() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refused
}

// setAccepted records that the Cell registered r.
func (r *reactor) setAccepted() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refused, r.starting = nil, nil
}

// setStarting records why Run could not start r yet, or nil once that is over.
// It keeps the refusal of an earlier Run, because the Cell has not accepted r.
func (r *reactor) setStarting(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.starting = err
}

func (r *reactor) setErr(rec store.Record, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs[errKeyOf(rec)] = &reactionErr{err: err, position: rec.Position, asked: time.Now()}
}

// clearErrs forgets the errors of the events that a grant is done with.
func (r *reactor) clearErrs(records []store.Record, p cellProgress) {
	if p.through == "" && (p.blocked != nil || p.none) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range records {
		if len(r.errs) == 0 {
			return
		}
		again := slices.ContainsFunc(p.errs, func(f eventErr) bool { return f.rec.Position == rec.Position })
		if e := r.errs[errKeyOf(rec)]; e != nil && e.position == rec.Position && !again {
			delete(r.errs, errKeyOf(rec))
		}
		if rec.Position == p.through {
			return
		}
	}
}

// withdrawErrs forgets the errors of events that any process has handled
// since, and all of them once the group is paused.
func (r *reactor) withdrawErrs(ctx context.Context) {
	due := map[errKey]*reactionErr{}
	r.mu.Lock()
	for k, e := range r.errs {
		// Ask about a few of them with each pull.
		if len(due) < 8 && time.Since(e.asked) >= time.Second {
			e.asked = time.Now()
			due[k] = e
		}
	}
	r.mu.Unlock()
	if len(due) == 0 {
		return
	}
	if r.paused(ctx) {
		r.mu.Lock()
		clear(r.errs)
		r.mu.Unlock()
		return
	}
	for k, e := range due {
		res, err := r.app.cell.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: r.name, Position: e.position}.Build())
		if err != nil || !res.GetPassed() {
			continue
		}
		r.mu.Lock()
		// A worker may have failed on the stream again meanwhile.
		if r.errs[k] == e {
			delete(r.errs, k)
		}
		r.mu.Unlock()
	}
}

func (r *reactor) paused(ctx context.Context) bool {
	res, err := r.app.cell.GetState(ctx, v.GetStateRequest_builder{Subscriber: r.name, Keys: []string{cellstate.GenerationKey(r.name)}}.Build())
	return err == nil && res.GetPaused()
}

func (r *reactor) react(ctx context.Context, rec store.Record, effects engine.ReactionEffects) (c *cause, err error) {
	if len(r.handlers[rec.Stream.Type]) == 0 {
		return &cause{}, nil
	}
	t := r.app.telemetry
	who := reactorAttrs(r)
	ctx, links := continuing(ctx, rec.TraceContext)
	ctx, span := t.tracer.Start(ctx, "urdr.react "+r.name, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
		trace.WithAttributes(append(who, streamAttr(rec.Stream.String()), eventAttr(rec), positionAttr(rec.Position))...))
	defer func() { t.endReaction(ctx, span, who, 1, err) }()
	c = &cause{eventRecord: rec, origin: following(rec), work: r.app.workIn(ctx), app: r.app, effects: effects}
	ctx = withOrigin(ctx, c.origin)
	for _, h := range r.handlers[rec.Stream.Type] {
		err := r.handlerError(h(ctx, rec, c))
		if se := (skipError{}); errors.As(err, &se) {
			slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", r.name, "position", rec.Position, "err", se.err)
			if c.skipped == "" {
				c.skipped = se.err.Error()
			}
			continue
		}
		if err != nil {
			return c, fmt.Errorf("%s %s at %s (%s version %d): %w", r.kind(), r.name, rec.Position, rec.Stream, rec.Version, err)
		}
	}
	return c, nil
}

func (r *reactor) runEvent(ctx context.Context, stream reactionStream, rec store.Record, effects engine.ReactionEffects) (engine.ReactionOutcome, error) {
	rec.Stream.Type = stream.streamType()
	if len(r.handlers[rec.Stream.Type]) == 0 {
		return engine.ReactionOutcome{}, fmt.Errorf("%w: group %s has no handler for %s events", engine.ErrNoHandler, r.name, rec.Stream.Type)
	}
	c, err := r.react(ctx, rec, effects)
	if err != nil {
		return engine.ReactionOutcome{}, err
	}
	return engine.ReactionOutcome{Timers: c.timers, Skipped: c.skipped}, nil
}
