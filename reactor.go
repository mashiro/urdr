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
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

type reactionStream interface{ streamType() string }
type reactionRunner = engine.ReactionRunner[reactionStream]

// Reactor runs side effects and commands in response to events across the
// shards of a Cell.
type Reactor struct {
	reactionRunner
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
	// superseded is what the last pull learned about version.
	superseded atomic.Bool
	relay      *Relay
	owner      Follower
	contract   *v.GroupContract
	contractID atomic.Value
	// fixed runs the fixed sends of an Action's handlers again, by processing ID.
	fixed         map[string]fixedLookup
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
	// refused is why this process gives the reactor no events.
	refused error
	// starting is why Run could not start the reactor yet.
	starting error
}

// ReactorOption configures a reactor or relay.
type ReactorOption func(*Reactor)

type workerShard struct {
	source string
	shard  int
}

// WithWorkers sets the number of concurrent Pull loops per reactor in this App (default one).
func WithWorkers(n int) ReactorOption {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithWorkers(%d) must be >= 1", n))
	}
	return func(r *Reactor) { r.workers = n }
}

// WithGiveUpAfter makes a Reactor or Action give up after failing for d
// (in an Action, only for events with exclusively optional handlers)
// and records that with the last error, as SkipFailed does. Without it, the
// reactor retries the event until it succeeds or is skipped, and the later
// events of its stream wait.
func WithGiveUpAfter(d time.Duration) ReactorOption {
	if d <= 0 {
		panic(fmt.Sprintf("urdr: WithGiveUpAfter(%v): give up after a positive duration", d))
	}
	return func(r *Reactor) { r.giveUpAfter = d }
}

// defaultMaxParked is for the few streams with an odd event. An outage or a bug
// fails most streams, so a small bound soon stops the shard and keeps the
// handler from being called for all of them.
const defaultMaxParked = 16

// UnlimitedRetries makes WithMaxRetries retry an event until it succeeds or is
// skipped.
const UnlimitedRetries = -1

// WithMaxParked bounds the streams that wait on each shard for a failed event
// of theirs (default 16). While a stream waits, the reactor goes on with the
// other streams of the shard. At the bound, the shard waits at the next failing
// event of another stream. With 0 every failure makes its shard wait.
func WithMaxParked(n int) ReactorOption {
	if n < 0 || n > math.MaxInt32 {
		panic(fmt.Sprintf("urdr: WithMaxParked(%d) must be >= 0", n))
	}
	return func(r *Reactor) { r.maxParked = n }
}

// WithMaxRetries sets how often a failing event is retried before its stream
// waits for an operator (default UnlimitedRetries). SkipFailed goes on after
// the event. Resume after Pause, or a higher WithHandlerVersion, retries all
// waiting streams. An event at which the shard itself waits is always retried.
// It excludes WithGiveUpAfter, which ends the retries by skipping the event.
func WithMaxRetries(n int) ReactorOption {
	if n < UnlimitedRetries || n > math.MaxInt32 {
		panic(fmt.Sprintf("urdr: WithMaxRetries(%d) must be >= 0 or UnlimitedRetries", n))
	}
	return func(r *Reactor) { r.maxRetries = n }
}

// WithMaxBackoff bounds the wait before a failing event is retried (default
// 30 seconds). The first wait is 100 milliseconds and each further failure
// doubles it. Up to a fifth more is added at random.
func WithMaxBackoff(d time.Duration) ReactorOption {
	if d < time.Millisecond {
		panic(fmt.Sprintf("urdr: WithMaxBackoff(%v) must be at least a millisecond", d))
	}
	return func(r *Reactor) { r.maxBackoff = d }
}

// StartPosition is where a reactor that has never run starts: FromBeginning,
// FromNow or FromReactor.
type StartPosition struct {
	now     bool
	reactor string
}

// FromBeginning starts at the first event of each shard, the default.
func FromBeginning() StartPosition { return StartPosition{} }

// FromNow starts after the events stored when Migrate or Run first starts
// the reactor.
func FromNow() StartPosition { return StartPosition{now: true} }

// FromReactor starts after the events the named reactor or relay has
// acknowledged on each shard. Use it to move a handler to a reactor of its
// own. The new reactor misses nothing, and can repeat what the other one is
// handling at that moment or handles until its old release stops.
//
// Reaction.IdempotencyKey is the same in both reactors, so an outside service
// can drop the repeats. Steps, sent commands and Delivery.EffectKey belong to
// one reactor and are done again.
//
// Migrate fails with FailedPrecondition when the named reactor has never
// started and there are events: the new one would react to all of them. The same
// happens when this App registers the name with another contract than the Cell.
func FromReactor(name string) StartPosition {
	if name == "" {
		panic("urdr: FromReactor needs the name of a reactor")
	}
	return StartPosition{reactor: name}
}

// WithStart chooses where a new reactor starts. It changes nothing for a
// reactor name that has started before.
func WithStart(p StartPosition) ReactorOption {
	return func(r *Reactor) { r.start = p }
}

// WithHandlerVersion fixes a View or Action's code revision in its contract.
// Changing it prevents that worker from starting on the same group.
//
// For a Reactor, WithHandlerVersion numbers what the reactor's handlers do, from 1. Raise it
// when a release changes them under the same reactor name. Once Migrate or Run
// of the new release has started version n, processes registering a lower
// version receive no more events and cannot acknowledge those they hold, so
// they cannot pass an event that only the new handlers take. Unacknowledged
// events are delivered again to the new handlers.
//
// Events acknowledged before stay passed: use a new reactor name for a handler
// that needs them. Rolling back needs Reactor.SetHandlerVersion or
// "urdr handler-version". Without the option the version is 0.
func WithHandlerVersion(n int) ReactorOption {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithHandlerVersion(%d) must be >= 1", n))
	}
	return func(r *Reactor) { r.version = uint64(n) }
}

const giveUpActor = cellstate.GiveUpActor

type reactionHandler func(ctx context.Context, r store.Record, c *cause) error

func (*Reactor) follower() {}

// NewReactor registers a reactor on app. Its progress is stored under name, and
// every process that uses the name shares it. A reactor under a new name starts
// where WithStart says, by default at the first event, and repeats the side
// effects of the old one.
func NewReactor(app *App, name string, opts ...ReactorOption) *Reactor {
	checkFollowerName(name)
	r := newReactor(app, name, opts...)
	if r.required {
		panic(fmt.Sprintf("urdr: WithRequiredProcessing on %q: only a View or an Action can own required processing", name))
	}
	return r
}

func newReactor(app *App, name string, opts ...ReactorOption) *Reactor {
	app.addReactor(name)
	r := &Reactor{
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
		panic(fmt.Sprintf("urdr: reactor %q ends its retries with both WithGiveUpAfter and WithMaxRetries", name))
	}

	app.checkStart(r)
	app.reactors = append(app.reactors, r)
	return r
}

// Reaction is an event passed to a reactor handler. Pass it on as the Cause of
// the commands, timers and steps of the handler.
type Reaction[E proto.Message] struct {
	Envelope[E]
	c *cause
}

func (r Reaction[E]) reaction() *cause { return r.c }

// Cause identifies the triggering reaction for Send and Step.
type Cause interface {
	reaction() *cause
}

func reactionOf(c Cause) *cause {
	if c != nil {
		if rc := c.reaction(); rc != nil {
			return rc
		}
	}
	panic("urdr: the Cause is not a Reaction a reactor passed to its handler (urdrtest.React runs a handler in a test)")
}

type cause struct {
	eventRecord store.Record
	reactor     string
	issued      int
	origin      store.Origin
	work        work
	timers      []engine.TimerChange
	skipped     string
	app         *App

	stepMu  sync.Mutex
	steps   map[string]store.Step
	running map[string]chan struct{}
	// late are the steps done and not written (cause.step).
	late []store.Step
	// written tells that steps are recorded for the event in the database,
	// as far as the reaction knows (stepped).
	written bool
	effects engine.ReactionEffects
}

func (c *cause) nextKey() string {
	c.issued++
	return "reaction/" + idempotency.Key(c.eventRecord.Position, c.reactor, "", uint64(c.issued), "command")
}

// React registers a handler for stream's events on reactor r. fn runs at least
// once per event: again when it returns an error, or when the process stops
// before the reactor's progress is stored. Make side effects safe to repeat with
// Step or IdempotencyKey. Return Skip to give up on the event.
func React[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], fn func(ctx context.Context, r Reaction[E]) error) {
	react(r, stream, nil, fn)
}

// react is React for a handler that takes the events of the cases named
// alone; of every case when cases is nil.
func react[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], cases []string, fn func(ctx context.Context, r Reaction[E]) error) {
	if r.batch != nil {
		panic("urdr: a batch observer needs its own reactor")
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
		return fn(ctx, Reaction[E]{Envelope: envelope(rec, e), c: c})
	})
}

func (r *Reactor) addHandler(typ string, takes func() []string, fn reactionHandler) {
	if r.takes == nil {
		r.takes = map[string][]func() []string{}
	}
	r.takes[typ] = append(r.takes[typ], takes)
	r.handlers[typ] = append(r.handlers[typ], fn)
}

// ReactTo is React for a single event case, the one that get returns, e.g.
// (*cartv1.CartEvent).GetItemAdded.
func ReactTo[S State[S, E], E, V proto.Message](r *Reactor, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, r Reaction[E], event V) error) {

	react(r, stream, casesTaken(stream.oneof, get), func(ctx context.Context, re Reaction[E]) error {
		if v := get(re.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, re, v)
		}
		return nil
	})
}

// ReactWithState is React for a handler that also takes the stream's state after
// the event, without the events that came later. Upcasters and snapshots apply
// as for a command, and so does WithStateCache: only the events it does not hold
// are read. A state that cannot be read is retried, like an error of fn.
func ReactWithState[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], fn func(ctx context.Context, r Reaction[E], state S) error) {
	React(r, stream, func(ctx context.Context, re Reaction[E]) error {
		state, err := stream.stateAfter(ctx, re)
		if err != nil {
			return err
		}
		return fn(ctx, re, state)
	})
}

// ReactToWithState is ReactWithState for a single event case, as ReactTo is
// React for one. The state is read only for events of that case.
func ReactToWithState[S State[S, E], E, V proto.Message](r *Reactor, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, r Reaction[E], state S, event V) error) {

	ReactTo(r, stream, get, func(ctx context.Context, re Reaction[E], event V) error {
		state, err := stream.stateAfter(ctx, re)
		if err != nil {
			return err
		}
		return fn(ctx, re, state, event)
	})
}

// stateAfter returns the state after the event reacted to. In a test without a
// store it is built from the events the test gives.
func (s *Stream[S, E]) stateAfter(ctx context.Context, re Reaction[E]) (S, error) {
	if re.c.effects == nil {
		state, _, err := s.StateAt(ctx, re.ID, re.Version)
		return state, err
	}
	var state S
	for _, data := range slices.Concat(re.c.effects.History(), [][]byte{re.c.eventRecord.Data}) {
		e, err := s.decode(store.Record{Stream: s.ref(re.ID), Data: data})
		if err != nil {
			return state, err
		}
		state = state.Apply(e)
	}
	return state, nil
}

// casesTaken returns the cases of a union whose events get returns a message
// for: those it does for an event that holds the case's empty message, and
// those whose message is of the type it returns. It returns nil, for
// every case, when it finds none or get panics: get is then no accessor of
// a case.
func casesTaken[E, V proto.Message](oneof protoreflect.OneofDescriptor, get func(E) V) []string {
	var zero E
	var none V
	want := none.ProtoReflect().Descriptor()
	var cases []string
	fields := oneof.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		if f.Message() == nil {
			continue
		}
		e := zero.ProtoReflect().New()
		e.Set(f, e.NewField(f))
		taken, ok := f.Message() == want, true
		if !taken {
			taken, ok = returnsFor(get, e.Interface().(E))
		}
		if !ok {
			return nil
		}
		if taken {
			cases = append(cases, string(f.Name()))
		}
	}
	return cases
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

// Skip marks a reaction error as final: the reactor logs err and goes on after
// the event as if it had succeeded, without a record of it in the database. A
// handler that has to find the event later stores that itself. As after a
// success, the event is handled again if the process stops, or loses its grant,
// before the reactor's progress is stored, or if another handler of the event
// fails.
func Skip(err error) error {
	return skipError{err}
}

type skipError struct{ err error }

func (e skipError) Error() string { return e.err.Error() }
func (e skipError) Unwrap() error { return e.err }

// pageLimit bounds the size of a page. Zero uses the default of the Cell.
func pageLimit(limit int) uint32 { return uint32(min(max(0, limit), 1000)) }

// Parked is a stream that waits for a reactor to handle an event of its that
// failed or waits for a View, while the reactor goes on with other streams
// (WithMaxParked).
type Parked struct {
	Type, ID string
	// Version is that of the event, at Position. Later events follow in order.
	Version  uint64
	Position string
	// Error is what the event last failed with, Failures times in a row
	// since Since. They are zero while the stream catches up, as is Position.
	Error    string
	Failures int
	Since    time.Time
	// RetryAt is when it is tried again. It is zero when the stream waits for
	// an operator (WithMaxRetries). Nothing is retried during a pause.
	RetryAt time.Time
	// Waiting says that the event did not fail, but waits for a View
	// (WithPublicView, WithAppliedView). Error names the View then, and Failures
	// is zero.
	Waiting bool
}

// Parked lists one page of parked streams. Pass the next cursor as after to
// continue. The last page has an empty one, and none has more than 1000
// streams. A page can be shorter than limit. SkipFailed goes on after the event.
func (r *Reactor) Parked(ctx context.Context, after string, limit int) ([]Parked, string, error) {
	page, err := r.app.cell.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: r.name, After: after, Limit: pageLimit(limit)}.Build())
	if err != nil {
		return nil, "", undecided(err)
	}
	out := make([]Parked, len(page.GetStreams()))
	for i, f := range page.GetStreams() {
		out[i] = Parked{Type: f.GetStreamType(), ID: f.GetStreamId(), Version: f.GetVersion(), Position: f.GetPosition(), Error: f.GetError(), Failures: int(f.GetFailures()), Since: micros(f.GetSinceMicros()), RetryAt: micros(f.GetRetryMicros()), Waiting: f.GetWaiting()}
	}
	return out, page.GetNext(), nil
}

// micros reads a time that is zero when unset.
func micros(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.UnixMicro(n).UTC()
}

// SkipFailed gives up on the failed event at position, or on that of the first
// failing shard if empty. The reactor never handles the event again.
func (r *Reactor) SkipFailed(ctx context.Context, position string) (err error) {
	return r.skipCell(ctx, position)
}

// Pause pauses the reactor across all processes and shards.
func (r *Reactor) Pause(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.pause "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()

	return r.pauseRemote(ctx, true)
}

// Resume resumes a paused reactor.
func (r *Reactor) Resume(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.resume "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()

	return r.pauseRemote(ctx, false)
}

// SetHandlerVersion hands the reactor to the processes registering version n,
// in every process and shard. Migrate and Run only raise the version. After a
// rollback, call it with the older release's version (0 without
// WithHandlerVersion) once no process of the newer release is left: one that
// starts later raises the version again. It fails with FailedPrecondition when
// the reactor has never started or is already at n.
func (r *Reactor) SetHandlerVersion(ctx context.Context, n int) error {
	if n < 0 {
		return connect.NewError(connect.CodeInvalidArgument, "handler version must not be negative")
	}
	return r.setHandlerVersion(ctx, uint64(n))
}

func (r *Reactor) setHandlerVersion(ctx context.Context, version uint64) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.handler_version "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()

	_, err = r.app.cell.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: r.name, HandlerVersion: version, Actor: ActorFrom(ctx)}.Build())
	return undecided(err)
}

// Err returns any error currently being retried by r in this process, also while
// Run tries to start it. If r gets no events here, because the Cell refuses its
// registration or the emission contract upcasts them in another way than this
// release, Err returns that until it is over. Err is about this process alone:
// App.Status tells what the Cell knows, and another release may be running r.
func (r *Reactor) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	errs := make([]error, 0, len(r.errs)+2)
	errs = append(errs, r.refused, r.starting)
	for _, err := range r.errs {
		errs = append(errs, err.err)
	}
	return errors.Join(errs...)
}

// Await waits until the reactor has handled every event of the command that
// returned token: its reaction returned, or the event was skipped or given up
// on. While a reaction keeps failing or the reactor is paused, Await waits
// until ctx ends. A command from before the reactor started is OutOfRange,
// because the reactor never gets its events. A handler that answers after a
// step of a process awaits the reactor with the token of its command; what the
// reaction did is then there to read.
func (r *Reactor) Await(ctx context.Context, token string) error {
	return awaitFollower(ctx, r.app, r.name, token)
}

func (r *Reactor) asFollower() Follower {
	if r.owner != nil {
		return r.owner
	}
	if r.relay != nil {
		return r.relay
	}
	return r
}

func (r *Reactor) kind() string {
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

// setRefused returns whether the reactor was not refused before.
func (r *Reactor) setRefused(err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	first := r.refused == nil
	r.refused, r.starting = err, nil
	return first
}

// refusal returns why this process gives r no events, or nil.
func (r *Reactor) refusal() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refused
}

// setAccepted records that the Cell registered r.
func (r *Reactor) setAccepted() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refused, r.starting = nil, nil
}

// setStarting records why Run could not start r yet, or nil once that is over.
// It keeps the refusal of an earlier Run, because the Cell has not accepted r.
func (r *Reactor) setStarting(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.starting = err
}

func (r *Reactor) setErr(rec store.Record, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs[errKeyOf(rec)] = &reactionErr{err: err, position: rec.Position, asked: time.Now()}
}

// clearErrs forgets the errors of the events that a grant is done with.
func (r *Reactor) clearErrs(records []store.Record, p cellProgress) {
	if p.through == "" && (p.blocked != nil || p.outage != nil) {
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
// since, and all of them once the reactor is paused.
func (r *Reactor) withdrawErrs(ctx context.Context) {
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

func (r *Reactor) paused(ctx context.Context) bool {
	res, err := r.app.cell.GetState(ctx, v.GetStateRequest_builder{Subscriber: r.name, Keys: []string{cellstate.GenerationKey(r.name)}}.Build())
	return err == nil && res.GetPaused()
}

func (r *Reactor) react(ctx context.Context, rec store.Record, effects engine.ReactionEffects, recorded map[string]store.Step) (c *cause, err error) {
	if len(r.handlers[rec.Stream.Type]) == 0 {
		return &cause{reactor: r.name}, nil
	}
	t := r.app.telemetry
	who := reactorAttrs(r)
	ctx, links := continuing(ctx, rec.TraceContext)
	ctx, span := t.tracer.Start(ctx, "urdr.react "+r.name, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
		trace.WithAttributes(append(who, streamAttr(rec.Stream.String()), eventAttr(rec), positionAttr(rec.Position))...))
	defer func() { t.endReaction(ctx, span, who, 1, err) }()
	c = &cause{eventRecord: rec, reactor: r.name, origin: following(rec), work: r.app.workIn(ctx), app: r.app, effects: effects}
	if recorded != nil {
		c.steps, c.running, c.written = recorded, map[string]chan struct{}{}, len(recorded) > 0
	}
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
			c.keep(ctx)
			return nil, fmt.Errorf("%s %s at %s (%s version %d): %w", r.kind(), r.name, rec.Position, rec.Stream, rec.Version, err)
		}
	}
	return c, nil
}

func (r *Reactor) runEvent(ctx context.Context, stream reactionStream, rec store.Record, effects engine.ReactionEffects, steps map[string]store.Step) (engine.ReactionOutcome, error) {
	rec.Stream.Type = stream.streamType()
	if len(r.handlers[rec.Stream.Type]) == 0 {
		return engine.ReactionOutcome{}, fmt.Errorf("%w: reactor %s has no handler for %s events", engine.ErrNoHandler, r.name, rec.Stream.Type)
	}
	c, err := r.react(ctx, rec, effects, steps)
	if err != nil {
		return engine.ReactionOutcome{}, err
	}
	return engine.ReactionOutcome{Timers: c.timers, Skipped: c.skipped}, nil
}
