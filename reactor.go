package urdr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/internal/testreact"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// Reactor reacts to events with side effects and commands, running sharded
// across all shards of the PostgreSQL event log.
type Reactor struct {
	app      *App
	name     string
	handlers map[string][]reactionHandler
	// takes tells, for each handler of a stream type, the cases of the
	// type's events it takes; nil for every case.
	takes         map[string][]func() []string
	workers       int
	giveUpAfter   time.Duration
	newEventsOnly bool
	relay         *Relay
	batch         func(context.Context, store.Store, []store.Record, []store.Step) (int, func(context.Context, store.Writer) error, error)

	mu   sync.Mutex
	errs map[workerShard]error
}

// ReactorOption configures a reactor or relay.
type ReactorOption func(*Reactor)

type workerShard struct {
	source string
	shard  int16
}

// WithWorkers sets concurrent shard worker groups (default min(shards, 8)).
// On a connected App it sets concurrent Pull loops per reactor (default one).
func WithWorkers(n int) ReactorOption {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithWorkers(%d) must be >= 1", n))
	}
	return func(r *Reactor) { r.workers = n }
}

// WithGiveUpAfter makes the reactor give up on an event after failing for d.
func WithGiveUpAfter(d time.Duration) ReactorOption {
	if d <= 0 {
		panic(fmt.Sprintf("urdr: WithGiveUpAfter(%v): give up after a positive duration", d))
	}
	return func(r *Reactor) { r.giveUpAfter = d }
}

// WithNewEventsOnly makes a new reactor start from the current shard heads
// instead of reacting to historical events.
func WithNewEventsOnly() ReactorOption {
	return func(r *Reactor) { r.newEventsOnly = true }
}

const giveUpActor = "urdr"

type reactionHandler func(ctx context.Context, r store.Record, c *cause) error

func (*Reactor) follower() {}

// NewReactor registers a reactor on app.
func NewReactor(app *App, name string, opts ...ReactorOption) *Reactor {
	app.addReactor(name)
	r := &Reactor{
		app:      app,
		name:     name,
		handlers: map[string][]reactionHandler{},
		workers:  app.defaultWorkers(),
		errs:     map[workerShard]error{},
	}
	for _, opt := range opts {
		opt(r)
	}
	if r.newEventsOnly && app.remote != nil && app.remote.cell == nil {
		app.singleStore("WithNewEventsOnly")
	}
	if r.giveUpAfter > 0 && app.remote != nil && app.remote.cell == nil {
		panic("urdr: WithGiveUpAfter is not supported on a connected App")
	}
	app.reactors = append(app.reactors, r)
	return r
}

// Reaction is an event passed to a reactor handler.
type Reaction[E proto.Message] struct {
	Envelope[E]
	c *cause
}

func (r Reaction[E]) reaction() *cause { return r.c }

// Cause identifies the triggering reaction for Send, Schedule, Cancel, and Step.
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
	db          store.Store
	eventRecord store.Record
	reactor     string
	key         store.EventKey
	storedAt    time.Time
	issued      int
	origin      store.Origin
	timers      map[string]store.TimerChange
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
	test    *testReaction
}

func (c *cause) write(s store.Store) func(context.Context, store.Writer) error {
	forget := c.stepped() && c.skipped == ""
	if len(c.timers) == 0 && c.skipped == "" && !forget {
		return nil
	}
	return func(ctx context.Context, tx store.Writer) error {
		for _, name := range slices.Sorted(maps.Keys(c.timers)) {
			if err := s.ChangeTimer(ctx, tx, c.timers[name]); err != nil {
				return err
			}
		}
		if c.skipped != "" {
			return s.Skip(ctx, tx, c.reactor, c.key, c.skipped)
		}
		if forget {
			return s.ForgetSteps(ctx, tx, c.reactor, c.key)
		}
		return nil
	}
}

func (c *cause) nextKey() string {
	c.issued++
	if c.app != nil && c.app.remote != nil {
		return "reaction/" + idempotency.Key(c.eventRecord.Position(), c.reactor, "", uint64(c.issued), "command")
	}
	return reactionKey(c.reactor, c.key, c.issued)
}

func (c *cause) changeTimer(command, id string, sc *store.Scheduled) {
	name := store.TimerName(c.reactor, command, id)
	if c.timers == nil {
		c.timers = map[string]store.TimerChange{}
	}
	c.timers[name] = store.TimerChange{Timer: name, Key: c.key, StoredAt: c.storedAt, Schedule: sc}
}

// React registers a handler for stream's events on reactor r.
func React[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], fn func(ctx context.Context, r Reaction[E]) error) {
	if r.app.remote != nil && r.app.remote.cell == nil {
		r.app.singleStore("React")
	}
	react(r, stream, nil, fn)
}

// react is React for a handler that takes the events of the cases named
// alone; of every case when cases is nil.
func react[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], cases []string, fn func(ctx context.Context, r Reaction[E]) error) {
	if r.batch != nil {
		panic("urdr: a batch observer needs its own reactor")
	}
	r.app.register("adding a handler to " + r.name)
	if r.takes == nil {
		r.takes = map[string][]func() []string{}
	}
	r.takes[stream.typ] = append(r.takes[stream.typ], func() []string {
		// An upcaster may give a stored event another case.
		if stream.upcast != nil {
			return nil
		}
		return cases
	})
	r.handlers[stream.typ] = append(r.handlers[stream.typ], func(ctx context.Context, rec store.Record, c *cause) error {
		e, err := stream.decode(rec)
		if err != nil {
			return err
		}
		return fn(ctx, Reaction[E]{Envelope: envelope(rec, e), c: c})
	})
}

// ReactTo registers a handler for a single event case of stream on reactor r.
func ReactTo[S State[S, E], E, V proto.Message](r *Reactor, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, r Reaction[E], event V) error) {
	if r.app.remote != nil && r.app.remote.cell == nil {
		r.app.singleStore("ReactTo")
	}
	react(r, stream, casesTaken(stream.oneof, get), func(ctx context.Context, re Reaction[E]) error {
		if v := get(re.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, re, v)
		}
		return nil
	})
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

// passed returns the events none of the reactor's handlers takes, for its
// rounds to pass without a reaction: nil, no event, for a relay, and for a
// reactor that takes every event of the application's stream types.
func (r *Reactor) passed() engine.Passed {
	if r.relay != nil {
		return nil
	}
	passed, any := engine.Passed{}, false
	for typ, oneof := range r.app.streams {
		handlers, takes := r.handlers[typ], r.takes[typ]
		if len(handlers) == 0 {
			any = true
			continue
		}
		passed[typ] = []string{}
		if len(takes) != len(handlers) {
			continue
		}
		taken := map[string]bool{}
		every := false
		for _, take := range takes {
			of := take()
			every = every || of == nil
			for _, name := range of {
				taken[name] = true
			}
		}
		if every {
			continue
		}
		fields := oneof.Fields()
		for i := range fields.Len() {
			if name := string(fields.Get(i).Name()); !taken[name] {
				passed[typ] = append(passed[typ], name)
				any = true
			}
		}
	}
	if !any {
		return nil
	}
	return passed
}

// Skip marks a reaction error as final so the reactor skips the event.
func Skip(err error) error {
	return skipError{err}
}

type skipError struct{ err error }

func (e skipError) Error() string { return e.err.Error() }
func (e skipError) Unwrap() error { return e.err }

// Skipped lists one page of skipped events. Pass the next position as
// after to continue. The last page has an empty next position.
func (r *Reactor) Skipped(ctx context.Context, after string, limit int) ([]Skipped, string, error) {
	if r.app.remote != nil && r.app.remote.cell != nil {
		page, next, err := cellstate.ListSkipped(ctx, r.app.remote.cell, r.name, after, limit)
		if err != nil {
			return nil, "", err
		}
		out := make([]Skipped, len(page))
		for i, sk := range page {
			out[i] = Skipped(sk)
		}
		return out, next, nil
	}
	out, err := skipped(ctx, r.app, r.name)
	if err != nil {
		return nil, "", err
	}
	if after != "" {
		i := slices.IndexFunc(out, func(s Skipped) bool { return s.Position == after })
		if i < 0 {
			return nil, "", connect.NewError(connect.CodeInvalidArgument, "unknown skipped position")
		}
		out = out[i+1:]
	}
	if limit <= 0 {
		limit = 100
	}
	if limit < len(out) {
		return out[:limit], out[limit-1].Position, nil
	}
	return out, "", nil
}

// Retry reacts again to a skipped event.
func (r *Reactor) Retry(ctx context.Context, position string) error {
	if r.app.remote != nil && r.app.remote.cell != nil {
		return r.retryCell(ctx, position)
	}
	if r.app.remote != nil {
		return singleStoreError()
	}
	key, err := engine.EventKey(ctx, r.app.engine.Store, position)
	if err != nil {
		return err
	}
	if key.IsZero() {
		return connect.NewError(connect.CodeInvalidArgument, "missing event position")
	}
	return r.retry(ctx, r.app.engine.Store, key)
}

func (r *Reactor) retry(ctx context.Context, st store.Store, key store.EventKey) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.retry "+r.name, attribute.String("urdr.reactor", r.name), eventKeyAttr(key))
	defer func() { end(err) }()
	err = st.RetryReaction(ctx, r.name, key, func(ctx context.Context, rec store.Record) (func(context.Context, store.Writer) error, error) {
		c, err := r.react(ctx, st, rec, nil, nil)
		if err != nil {
			return nil, err
		}
		return c.write(st), nil
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotSkipped):
		return notSkipped(r.name, key)
	case errors.As(err, new(engine.ApplyError)):
		return retryFailed(err)
	default:
		return engine.Failure(err)
	}
}

// SkipFailed skips the event at position, or the first failing shard if empty.
func (r *Reactor) SkipFailed(ctx context.Context, position string) (err error) {
	if r.app.remote != nil && r.app.remote.cell != nil {
		return r.skipCell(ctx, position)
	}
	if r.app.remote != nil {
		return singleStoreError()
	}
	key, err := engine.EventKey(ctx, r.app.engine.Store, position)
	if err != nil {
		return err
	}
	ctx, end := r.app.telemetry.start(ctx, "urdr.skip "+r.name, attribute.String("urdr.reactor", r.name), eventKeyAttr(key))
	defer func() { end(err) }()
	defer r.app.engine.Resume()
	if err := r.app.engine.Store.SkipReaction(ctx, r.name, key, ActorFrom(ctx)); err != nil {
		return skipFailedErr(err, "reactor "+r.name, key)
	}
	return nil
}

// Pause pauses the reactor across all processes and shards.
func (r *Reactor) Pause(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.pause "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()
	// The reactors of this process know before the store's notice comes.
	if r.app.remote != nil {
		return r.pauseRemote(ctx, true)
	}
	defer r.app.engine.Resume()
	return adminsvc.PauseError(r.app.engine.Store.Pause(ctx, r.name, ActorFrom(ctx)), r.name)
}

// Resume resumes a paused reactor.
func (r *Reactor) Resume(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.resume "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()
	if r.app.remote != nil {
		return r.pauseRemote(ctx, false)
	}
	defer r.app.engine.Resume()
	return adminsvc.PauseError(r.app.engine.Store.Unpause(ctx, r.name, ActorFrom(ctx)), r.name)
}

// Err returns any error currently being retried by r in this process.
func (r *Reactor) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	errs := make([]error, 0, len(r.errs))
	for _, err := range r.errs {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Await waits until the reactor has handled every event named in token: its
// reaction returned, or the event was skipped or given up on. While a
// reaction keeps failing or the reactor is paused, Await waits until ctx
// ends. A handler that answers after a step of a process awaits the reactor
// with the token of its command; what the reaction did is then there to read.
func (r *Reactor) Await(ctx context.Context, token string) error {
	return awaitFollower(ctx, r.app, r.name, token)
}

func (r *Reactor) asFollower() Follower {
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

const recordEvery = 100 * time.Millisecond

func (r *Reactor) run(ctx context.Context, source string, e *engine.Engine) {
	rep := &reporter{store: e.Store, telemetry: r.app.telemetry, name: r.name, reactor: r.name, who: tracing.Reactor(r.name)}
	var sinceMu sync.Mutex
	since := map[int16]timedFailure{}
	clearFailure := func(shard int16) {
		sinceMu.Lock()
		delete(since, shard)
		sinceMu.Unlock()
		r.setErr(workerShard{source, shard}, nil)
	}

	batch := r.reactBatch
	if r.batch != nil {
		batch = r.batch
	}
	react := func(ctx context.Context, records []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
		return batch(ctx, e.Store, records, steps)
	}
	if r.relay != nil {
		react = r.relay.batch()
	}

	due := func(failing store.EventKey) bool {
		sinceMu.Lock()
		defer sinceMu.Unlock()
		first := since[failing.Shard]
		return r.giveUpAfter > 0 && first.key == failing && !first.at.IsZero() && time.Since(first.at) >= r.giveUpAfter
	}

	e.React(ctx, r.name, r.workers, engine.BatchSize, r.passed(), react, func(failing store.EventKey, err error) (paused bool) {
		if err == nil {
			rep.passed(failing.Shard)
			clearFailure(failing.Shard)
			return false
		}
		if due(failing) {
			rep.passed(failing.Shard)
		}
		f, paused, ok := rep.report(ctx, failing, err, false)
		if paused {
			clearFailure(failing.Shard)
			return true
		}
		if ok {
			sinceMu.Lock()
			since[failing.Shard] = timedFailure{key: failing, at: f.Since}
			sinceMu.Unlock()
		}
		r.setErr(workerShard{source, failing.Shard}, err)
		if ok && due(failing) {
			r.giveUp(ctx, e, failing, err)
		}
		return false
	})
}

func (r *Reactor) reactBatch(ctx context.Context, db store.Store, records []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
	start := time.Now()
	for j, rec := range records {
		if len(r.handlers[rec.Stream.Type]) == 0 {
			continue
		}
		if ctx.Err() != nil {
			return j, nil, nil
		}
		// The steps the round read for the event: the reaction does not
		// read them again.
		recorded := map[string]store.Step{}
		for _, st := range steps {
			if st.Key == rec.Key() {
				recorded[st.Name] = st
			}
		}
		c, err := r.react(ctx, db, rec, nil, recorded)
		if err != nil {
			return j, nil, err
		}
		if write := c.write(db); write != nil || ctx.Err() != nil || time.Since(start) >= recordEvery {
			return j + 1, write, nil
		}
	}
	return len(records), nil, nil
}

func (r *Reactor) setErr(shard workerShard, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		delete(r.errs, shard)
	} else {
		r.errs[shard] = err
	}
}

func (r *Reactor) giveUp(ctx context.Context, e *engine.Engine, key store.EventKey, err error) {
	ctx, end := r.app.telemetry.startRoot(ctx, "urdr.skip "+r.name, append(tracing.Reactor(r.name), eventKeyAttr(key))...)
	serr := e.Store.SkipReaction(ctx, r.name, key, giveUpActor)
	e.Resume()
	switch {
	case serr == nil:
		end(nil)
		slog.ErrorContext(ctx, "urdr: a reactor gave up on an event it kept failing on", "reactor", r.name,
			"event_key", key, "after", r.giveUpAfter, "err", err)
	case errors.Is(serr, store.ErrNotFailing):
		end(nil)
	default:
		end(serr)
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: giving up on an event failed; retrying it", "reactor", r.name, "event_key", key, "err", serr)
		}
	}
}

func (r *Reactor) react(ctx context.Context, db store.Store, rec store.Record, test *testReaction, recorded map[string]store.Step) (c *cause, err error) {
	if len(r.handlers[rec.Stream.Type]) == 0 {
		return &cause{reactor: r.name, key: rec.Key(), storedAt: storedAt(rec)}, nil
	}
	t := r.app.telemetry
	who := reactorAttrs(r)
	ctx, links := continuing(ctx, rec.TraceContext)
	ctx, span := t.tracer.Start(ctx, "urdr.react "+r.name, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
		trace.WithAttributes(append(who, streamAttr(rec.Stream.String()), eventAttr(rec), eventKeyAttr(rec.Key()))...))
	defer func() { t.endReaction(ctx, span, who, 1, err) }()
	if rec.Source == "" && db != nil {
		rec.Source, err = db.Source(ctx)
		if err != nil {
			return nil, err
		}
	}
	c = &cause{db: db, eventRecord: rec, reactor: r.name, key: rec.Key(), storedAt: storedAt(rec), origin: following(rec), app: r.app, test: test}
	if recorded != nil {
		c.steps, c.running, c.written = recorded, map[string]chan struct{}{}, len(recorded) > 0
	}
	ctx = withOrigin(ctx, c.origin)
	for _, h := range r.handlers[rec.Stream.Type] {
		err := h(ctx, rec, c)
		if se := (skipError{}); errors.As(err, &se) {
			slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", r.name, "event_key", rec.Key(), "err", se.err)
			if c.skipped == "" {
				c.skipped = se.err.Error()
			}
			continue
		}
		if err != nil {
			c.keep(ctx)
			return nil, engine.ApplyError{Key: rec.Key(), Err: fmt.Errorf("%s %s at %s (%s version %d): %w", r.kind(), r.name, rec.Key(), rec.Stream, rec.Version, err)}
		}
	}
	if c.skipped != "" {
		// The steps of an event the reaction gave up on stay.
		c.keep(ctx)
	}
	return c, nil
}

type testReaction struct {
	rejections map[string]connect.Code
	sent       []testreact.Sent
	recorded   map[string]testreact.Step
	mu         sync.Mutex
	ran        []string
}

func (t *testReaction) record(command string, cmd proto.Message) error {
	data, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	t.sent = append(t.sent, testreact.Sent{Command: command, Data: data})
	return nil
}

func (t *testReaction) run(step string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ran = append(t.ran, step)
}

func (t *testReaction) rejection(command string) *connect.Error {
	if code, ok := t.rejections[command]; ok {
		return connect.NewError(code, command+" rejected by the test")
	}
	return nil
}

func init() {
	testreact.React = func(ctx context.Context, reactor, stream any, rec store.Record, given testreact.Given) testreact.Result {
		r := reactor.(*Reactor)
		rec.Stream.Type = stream.(interface{ streamType() string }).streamType()
		if len(r.handlers[rec.Stream.Type]) == 0 {
			return testreact.Result{Err: fmt.Errorf("%w: reactor %s has no handler for %s events", testreact.ErrNoHandler, r.name, rec.Stream.Type)}
		}
		test := &testReaction{rejections: given.Rejections, recorded: given.Steps}
		c, err := r.react(ctx, r.app.engine.Store, rec, test, nil)
		out := testreact.Result{Sent: test.sent, Steps: test.ran, Err: err}
		if err != nil {
			return out
		}
		out.Skipped = c.skipped
		for _, name := range slices.Sorted(maps.Keys(c.timers)) {
			ch := c.timers[name]
			_, command, id, _ := store.ParseTimer(name)
			t := testreact.Timer{ID: id, Command: command, Canceled: ch.Schedule == nil}
			if ch.Schedule != nil {
				t.Due, t.Data = ch.Schedule.Due, ch.Schedule.Data
			}
			out.Timers = append(out.Timers, t)
		}
		return out
	}
}

// storedAt is the time a timer's changes by events of different shards are
// ordered by: the store's at the append, or the event's own for a record a
// test made.
func storedAt(rec store.Record) time.Time {
	if rec.StoredAt.IsZero() {
		return rec.RecordedAt
	}
	return rec.StoredAt
}
