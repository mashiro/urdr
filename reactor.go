package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/testreact"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// Reactor reacts to events with side effects and commands, after they are
// stored. Each event is handled at least once: a reaction that fails is
// retried, and the reactor moves past an event only once its reaction
// succeeds. Commands a reaction sends or schedules carry ids derived from
// the event, so a retried reaction does not run them twice, and a side
// effect it does as a step (Step) is not done again once its result is
// recorded.
type Reactor struct {
	app      *App
	name     string
	handlers map[string][]reactionHandler
	// partitions is how many partitions the reactor runs in: 1 unless
	// WithPartitions says otherwise.
	partitions int
	// giveUpAfter is how long a partition retries an event before it
	// gives up on it (WithGiveUpAfter); 0 retries for ever.
	giveUpAfter time.Duration
	// newEventsOnly is whether the reactor, when nothing is recorded for
	// it, starts after the events stored by then (WithNewEventsOnly).
	newEventsOnly bool
	// relay is the relay the reactor runs for, which publishes the events
	// a batch at a time in place of reacting to each; nil for a reactor
	// of the application's.
	relay *Relay

	mu sync.Mutex
	// errs are the errors each partition is retrying in this process.
	errs []error

	seedMu sync.Mutex
	// seeded is whether Run has moved the reactor onto its partitions'
	// names (Seed) in this process.
	seeded bool
}

// ReactorOption configures a reactor.
type ReactorOption func(*Reactor)

// WithPartitions runs the reactor in n partitions, each reacting to the events
// of its own streams: a stream's events stay in order, a failing reaction
// holds up only its partition's later events, and the partitions run at the
// same time. Each partition holds the connections a reactor does. Changing
// n goes on from the earliest position of the old partitions, as it is
// when the first Run of a process with the new n runs the reactor (not
// when App.Migrate runs, which leaves a reactor that has run as it is),
// so events some of them had passed are reacted to again (as any retry
// may be); what any partition gave up on is recorded under the
// reactor's name, so it stays listed whatever the partitions. Going
// back to an n used before goes on from where the reactor is, not from
// where that n was left. While processes with the old and the new n run
// side by side (a rolling deploy), both react, each from where it was;
// what the old ones react to after the first process with the new n
// ran the reactor, the new ones react to again.
func WithPartitions(n int) ReactorOption {
	return func(r *Reactor) { r.partitions = n }
}

// WithGiveUpAfter makes the reactor give up on an event that its reactions
// have failed on for d, as SkipFailed does: at the first failure after d
// since the partition began failing on the event (as the database
// recorded it, so a restart does not start over), it records the event as
// skipped (Skipped lists it, Retry reacts to it again) and goes on after
// it. The request (AdminService.ListRequests) is recorded as done by the
// actor "urdr". Choose d above the outages the reactions should outlast:
// an event given up on is reacted to again only when retried. Without it,
// a reactor retries an event until its reaction succeeds or an operator
// skips it. It panics when d is not positive.
func WithGiveUpAfter(d time.Duration) ReactorOption {
	if d <= 0 {
		panic(fmt.Sprintf("urdr: WithGiveUpAfter(%v): give up after a positive duration", d))
	}
	return func(r *Reactor) { r.giveUpAfter = d }
}

// WithNewEventsOnly makes a reactor that is new start at the events
// stored from then on, instead of reacting to every event there is: when
// nothing is recorded for the reactor (no position under its name or its
// partitions' names, and no names), each of its partitions is recorded at
// the last event a projection could read at that moment, so that adding
// a reactor to an application with a history does not send its mails for
// all of it. The moment is App.Migrate's, in an application that
// migrates before it serves or runs: Migrate records where a reactor
// nothing is recorded for starts, so an event stored after it returned
// is reacted to, whenever Run starts. In a process that runs without
// migrating, it is when Run first runs the reactor, and an event stored
// before that, also by this process, is not reacted to. An event whose
// transaction had not committed at that moment, or that was still held
// back, is reacted to. For a reactor that has run before, also one
// whose partitions changed, it does nothing: the reactor goes on from
// where it was. Where it starts is decided once, by the first process to
// migrate with it or to run it: while processes with and without the
// option run side by side (a rolling deploy), the first one decides.
func WithNewEventsOnly() ReactorOption {
	return func(r *Reactor) { r.newEventsOnly = true }
}

// giveUpActor is the actor recorded for an event a reactor gave up on
// (WithGiveUpAfter).
const giveUpActor = "urdr"

type reactionHandler func(ctx context.Context, r store.Record, c *cause) error

func (*Reactor) follower() {}

// NewReactor registers a reactor. Its name shares the namespace of
// projections, and like theirs holds no #, which its partitions' names
// use: it panics on one that does.
func NewReactor(app *App, name string, opts ...ReactorOption) *Reactor {
	app.addProjection(name)
	r := &Reactor{app: app, name: name, handlers: map[string][]reactionHandler{}, partitions: 1}
	for _, opt := range opts {
		opt(r)
	}
	if r.partitions < 1 {
		panic(fmt.Sprintf("urdr: WithPartitions(%d): a reactor runs in at least one partition", r.partitions))
	}
	r.errs = make([]error, r.partitions)
	app.reactors = append(app.reactors, r)
	return r
}

// Reaction is an event to react to. It is the Cause of the commands the
// reaction sends or schedules.
type Reaction[E proto.Message] struct {
	Envelope[E]
	c *cause
}

func (r Reaction[E]) reaction() *cause { return r.c }

// Cause is what derives the ids of the commands a reaction sends or
// schedules, and what its steps are recorded for: a Reaction.
type Cause interface {
	reaction() *cause
}

// reactionOf returns the reaction a Cause is. It panics for one that no
// reactor made (a nil Cause, or a Reaction that is not the one a handler
// was passed), which has no event to derive anything from.
func reactionOf(c Cause) *cause {
	if c != nil {
		if rc := c.reaction(); rc != nil {
			return rc
		}
	}
	panic("urdr: the Cause is not a Reaction a reactor passed to its handler (urdrtest.React runs a handler in a test)")
}

// cause numbers the commands one reaction to one event issues; a retried
// reaction issuing them in the same order gives them the same ids.
type cause struct {
	reactor  string
	position uint64
	issued   int
	// origin is what the commands carry on to their events.
	origin store.Origin
	// timers are the reaction's last change to each of the reactor's
	// timers it changed, by timer, and skipped why it gave up on the event
	// (empty if it did not): stored once the reaction ends, so that nothing
	// is written while it runs.
	timers  map[string]store.TimerChange
	skipped string
	// app is the reactor's: its store keeps the reaction's steps, and
	// its tracer makes their spans.
	app *App
	// steps are the steps recorded for the event (Step), by name: read
	// from the database when the reaction first calls one, and nil until
	// then. running holds, by name, the steps whose functions run, each
	// a channel closed when it is done. stepMu guards both, as a reaction
	// may run steps at once.
	stepMu  sync.Mutex
	steps   map[string]store.Step
	running map[string]chan struct{}
	// test records the commands sent and the steps run when urdrtest.React
	// runs the reaction, instead of running or recording them; nil
	// otherwise.
	test *testReaction
}

// write stores the reaction's timer changes and what it gave up on (under
// the reactor's name, whatever its partition), and forgets the event's
// steps. It is nil when there is nothing to store, so that the store can
// record the reactor's position alone.
func (c *cause) write(s store.Store) func(context.Context, *sql.Tx) error {
	// The steps of an event the reaction gave up on stay, for a retry to
	// go on after them.
	forget := c.stepped() && c.skipped == ""
	if len(c.timers) == 0 && c.skipped == "" && !forget {
		return nil
	}
	return func(ctx context.Context, tx *sql.Tx) error {
		// In the timers' order, so that two transactions changing the same
		// timers do not wait for each other.
		for _, name := range slices.Sorted(maps.Keys(c.timers)) {
			if err := s.ChangeTimer(ctx, tx, c.timers[name]); err != nil {
				return err
			}
		}
		if c.skipped != "" {
			return s.Skip(ctx, tx, c.reactor, c.position, c.skipped)
		}
		if forget {
			return s.ForgetSteps(ctx, tx, c.reactor, c.position)
		}
		return nil
	}
}

func (c *cause) nextKey() string {
	c.issued++
	return reactionKey(c.reactor, c.position, c.issued)
}

// changeTimer changes the reactor's timer of the command named command
// with the application's id, in place of the reaction's earlier change to
// it; sc is nil to cancel it.
func (c *cause) changeTimer(command, id string, sc *store.Scheduled) {
	name := store.TimerName(c.reactor, command, id)
	if c.timers == nil {
		c.timers = map[string]store.TimerChange{}
	}
	c.timers[name] = store.TimerChange{Timer: name, Position: c.position, Schedule: sc}
}

// React makes the reactor handle the stream type's events with fn.
func React[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], fn func(ctx context.Context, r Reaction[E]) error) {
	r.app.register("adding a handler to " + r.name)
	r.handlers[stream.typ] = append(r.handlers[stream.typ], func(ctx context.Context, rec store.Record, c *cause) error {
		e, err := stream.decode(rec)
		if err != nil {
			return err
		}
		return fn(ctx, Reaction[E]{Envelope: envelope(rec, e), c: c})
	})
}

// ReactTo makes the reactor handle one of the stream type's events with fn,
// passing the others by: get is the union's getter for that event, e.g.
// (*orderv1.OrderEvent).GetPlaced. A reactor's handlers for a stream type
// run in the order they were registered.
func ReactTo[S State[S, E], E, V proto.Message](r *Reactor, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, r Reaction[E], event V) error) {
	React(r, stream, func(ctx context.Context, re Reaction[E]) error {
		if v := get(re.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, re, v)
		}
		return nil
	})
}

// Skip marks a reaction's error as final: the reactor records it and moves
// past the event instead of retrying. The event's other handlers still run.
func Skip(err error) error {
	return skipError{err}
}

type skipError struct{ err error }

func (e skipError) Error() string { return e.err.Error() }
func (e skipError) Unwrap() error { return e.err }

// Skipped returns the events the reactor gave up on (Skip), in position
// order. They are recorded under the reactor's name whatever partition gave
// up on them, so they stay listed when the partitions change.
func (r *Reactor) Skipped(ctx context.Context) ([]Skipped, error) {
	return skipped(ctx, r.app, r.name)
}

// Retry reacts to an event the reactor gave up on, now, and forgets that it
// did when the reaction succeeds; a reaction that skips it again records
// the new error. It is NotFound when the event was not skipped. Commands
// the reaction sent before keep their ids, so they do not run again, the
// steps it recorded (Step) are not done again, and
// its changes to a timer that the skipped reaction or a later event
// changed are ignored. As in
// Run, nothing is written while the reaction runs, and two retries of the
// reactor do not run at once.
func (r *Reactor) Retry(ctx context.Context, position uint64) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.retry "+r.name, attribute.String("urdr.reactor", r.name), positionAttr(position))
	defer func() { end(err) }()
	st := r.app.engine.Store
	err = st.RetryReaction(ctx, r.name, position, func(ctx context.Context, rec store.Record) (func(context.Context, *sql.Tx) error, error) {
		c, err := r.react(ctx, rec, nil)
		if err != nil {
			return nil, err
		}
		return c.write(st), nil
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotSkipped):
		return notSkipped(r.name, position)
	case errors.As(err, new(engine.ApplyError)):
		return retryFailed(err)
	default:
		return engine.Failure(err)
	}
}

// SkipFailed gives up on the event at the position, which the reactor (one
// of its partitions) keeps failing on: it records it as skipped (Skipped
// lists it, Retry reacts to it later) and goes on after it, in every
// process running the reactor, without waiting for the next retry. Nothing
// the failed reaction tried is stored (its timers), and the commands it
// sent stay sent. With position 0 it skips the event the reactor fails on,
// when one partition does. It is FailedPrecondition when the reactor does
// not fail on the event. The requests (AdminService.ListRequests) list it
// as done by ctx's actor (WithActor), under the partition's name.
func (r *Reactor) SkipFailed(ctx context.Context, position uint64) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.skip "+r.name, attribute.String("urdr.reactor", r.name), positionAttr(position))
	defer func() { end(err) }()
	st := r.app.engine.Store
	failures, err := st.Failures(ctx)
	if err != nil {
		return engine.Failure(err)
	}
	names := r.followerNames()
	var failing []store.Failure
	for _, f := range failures {
		if slices.Contains(names, f.Name) && (position == 0 || f.Position == position) {
			failing = append(failing, f)
		}
	}
	switch len(failing) {
	case 0:
		return skipFailedErr(store.ErrNotFailing, "reactor "+r.name, position)
	case 1:
	default:
		return connect.Errorf(connect.CodeFailedPrecondition, "reactor %s fails on events in %d partitions; name the event's position", r.name, len(failing))
	}
	f := failing[0]
	// The partition, and the position when none was named, are known
	// only now.
	trace.SpanFromContext(ctx).SetAttributes(append(tracing.Reactor(f.Name), positionAttr(f.Position))...)
	if err := st.SkipReaction(ctx, r.name, f.Name, f.Position, ActorFrom(ctx)); err != nil {
		return skipFailedErr(err, "reactor "+f.Name, position)
	}
	return nil
}

// Pause makes the reactor begin no more reactions, in every process
// running it, until Resume: while what its reactions call is down, say,
// when retrying only adds to it. It is recorded in the database under
// the reactor's name, for all its partitions, so it holds across
// restarts, and any process can call it, also one whose Run does not run
// the reactor. A reaction in progress finishes and is recorded as usual,
// and a round that begins after the pause reads nothing. A partition
// that has read a batch records its position after the reactions begun
// within 100 ms, and the rest of the batch stops where the store learns
// of the pause: store/postgres and store/sqlite in the statement that
// records the position, so no reaction begins once the partition has
// next recorded it; the default adapter (store/sql, so MySQL) from the
// notice of the pause, so none begins once the partition has recorded
// its position after its process heard of it, which is at once in the
// process that paused, and otherwise from the store's Signal or the
// adapter's look at the database every 100 ms. A process that hears of
// it later than its batch takes finishes the batch.
//
// Events are stored meanwhile as ever: the reactor falls behind (Status
// shows it Paused, and Settle does not wait for it), reports no error,
// and goes on from where it was when resumed. Pausing forgets the
// failures recorded for the reactor, and none is recorded while it is
// paused: a reaction in progress that fails after the pause is tried
// again after the Resume, and WithGiveUpAfter counts from the first
// failure after it.
//
// What does not pause: the commands the reactor's timers have scheduled
// run when they are due, since Run sends them, not a reaction
// (AdminService's CancelScheduledCommand cancels one); Retry still reacts
// to a skipped event, which is an operator's own request; and a stream
// is not deleted (Stream.Delete) while the reactor has not passed its
// events.
//
// It is FailedPrecondition when the reactor is already paused. The
// requests (AdminService.ListRequests) list it as done by ctx's actor
// (WithActor).
func (r *Reactor) Pause(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.pause "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()
	return adminsvc.PauseError(r.app.engine.Store.Pause(ctx, r.name, ActorFrom(ctx)), r.name)
}

// Resume makes a paused reactor go on from where it was, in every process
// running it. It is FailedPrecondition when the reactor is not paused.
// The requests list it as Pause's are.
func (r *Reactor) Resume(ctx context.Context) (err error) {
	ctx, end := r.app.telemetry.start(ctx, "urdr.resume "+r.name, attribute.String("urdr.reactor", r.name))
	defer func() { end(err) }()
	return adminsvc.PauseError(r.app.engine.Store.Unpause(ctx, r.name, ActorFrom(ctx)), r.name)
}

// Err returns an error the reactor is retrying in this process, or nil.
func (r *Reactor) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return errors.Join(r.errs...)
}

// asFollower is what Only and Except name the reactor by: its relay, when
// it runs for one.
func (r *Reactor) asFollower() Follower {
	if r.relay != nil {
		return r.relay
	}
	return r
}

// kind is what the reactor's errors call it.
func (r *Reactor) kind() string {
	if r.relay != nil {
		return "relay"
	}
	return "reactor"
}

// partitionErr returns the error a partition is retrying, or nil.
func (r *Reactor) partitionErr(i int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.errs[i]
}

// partitionName is the name a partition records its position under: the
// reactor's own when it is not partitioned.
func (r *Reactor) partitionName(i int) string {
	return engine.PartitionName(r.name, i, r.partitions)
}

// followerNames are the names the reactor records its positions under.
func (r *Reactor) followerNames() []string {
	names := make([]string, r.partitions)
	for i := range names {
		names[i] = r.partitionName(i)
	}
	return names
}

// partition returns the partition a stream's events go to.
func (r *Reactor) partition(s store.StreamRef) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s.Type))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(s.ID))
	return int(h.Sum32() % uint32(r.partitions))
}

// runners return what runs each partition until ctx ends.
func (r *Reactor) runners() []func(context.Context) {
	runners := make([]func(context.Context), r.partitions)
	for i := range runners {
		runners[i] = func(ctx context.Context) { r.run(ctx, i) }
	}
	return runners
}

// seed records the names the reactor keeps its positions under with
// record, in the span start starts. Run's is Store.Seed, in a trace of
// its own: it decides where the reactor starts when nothing is recorded
// for it, and moves it onto its partitions' names when others are.
// Migrate's is Store.SeedNew, in a child of its span, which does only
// the first: the processes of the deployment before may still run the
// reactor under the names recorded.
func (r *Reactor) seed(ctx context.Context, start func(context.Context, string, ...attribute.KeyValue) (context.Context, func(error)),
	record func(ctx context.Context, reactor string, current []string, newEventsOnly bool) error) error {
	ctx, end := start(ctx, "urdr.seed "+r.name, attribute.String("urdr.reactor", r.name))
	err := record(ctx, r.name, r.followerNames(), r.newEventsOnly)
	end(err)
	return err
}

// seedOnce seeds the reactor before its first partition runs, once per
// process, retrying until it has or ctx ends: it then reports false.
// For a new reactor that Migrate has placed this changes nothing; it
// places one in a process that runs without migrating, and moves one
// whose partitions changed.
func (r *Reactor) seedOnce(ctx context.Context) bool {
	r.seedMu.Lock()
	defer r.seedMu.Unlock()
	for !r.seeded {
		err := r.seed(ctx, r.app.telemetry.startRoot, r.app.engine.Store.Seed)
		if err == nil {
			r.seeded = true
			break
		}
		slog.WarnContext(ctx, "urdr: seeding a reactor's partitions failed; retrying", "reactor", r.name, "err", err)
		if !engine.Sleep(ctx, time.Second) {
			return false
		}
	}
	return true
}

// recordEvery bounds how long a reactor partition reacts to events of a
// batch before recording its position.
const recordEvery = 100 * time.Millisecond

func (r *Reactor) run(ctx context.Context, i int) {
	if !r.seedOnce(ctx) {
		return
	}
	name := r.partitionName(i)
	rep := &reporter{store: r.app.engine.Store, telemetry: r.app.telemetry, name: name, reactor: r.name, who: tracing.Reactor(name)}
	// since is when the partition began failing on the event at sinceAt,
	// as the database last told, or zero.
	var since time.Time
	var sinceAt uint64
	// A batch at a time: the position is recorded once for the events
	// reacted to one after another, those of other partitions and of stream
	// types the reactor has no handler for among them, rather than after
	// each reaction. It is recorded sooner after a reaction that changes
	// timers or gives up on its event, which are written with it, and once
	// recordEvery has passed, so that a process stopping repeats few
	// reactions however long they take.
	react := func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		start := time.Now()
		for j, rec := range records {
			if len(r.handlers[rec.Stream.Type]) == 0 || r.partitions > 1 && r.partition(rec.Stream) != i {
				continue
			}
			if ctx.Err() != nil {
				// Stopping: the reactions so far are recorded, and no more
				// begin.
				return j, nil, nil
			}
			c, err := r.react(ctx, rec, nil)
			if err != nil {
				// The reactions before it are recorded.
				return j, nil, err
			}
			if write := c.write(r.app.engine.Store); write != nil || ctx.Err() != nil || time.Since(start) >= recordEvery {
				return j + 1, write, nil
			}
		}
		return len(records), nil, nil
	}
	if r.relay != nil {
		react = r.relay.batch(i)
	}
	// due reports whether the partition has failed on the event for as
	// long as WithGiveUpAfter says, by what the database last told.
	due := func(failing uint64) bool {
		return r.giveUpAfter > 0 && sinceAt == failing && !since.IsZero() && time.Since(since) >= r.giveUpAfter
	}
	r.app.engine.React(ctx, r.name, name, engine.BatchSize, react, func(failing uint64, err error) (paused bool) {
		if err == nil {
			rep.passed()
			since = time.Time{}
			r.setErr(i, nil)
			return false
		}
		if due(failing) {
			// The database is asked again before the partition gives up:
			// what it told may be of a failure that a pause has forgotten
			// since, and the event then fails from now.
			rep.passed()
		}
		// Recorded before Err reports it, so that Status shows it then.
		f, paused, ok := rep.report(ctx, failing, err, false)
		if paused {
			// Nothing is recorded, nor reported here: the reaction is
			// tried again once the reactor is resumed.
			since = time.Time{}
			r.setErr(i, nil)
			return true
		}
		if ok {
			since, sinceAt = f.Since, failing
		}
		r.setErr(i, err)
		// Only on what the database told just now: when it could not
		// be asked, since is what it told before, perhaps of a failure
		// a pause has forgotten.
		if ok && due(failing) {
			r.giveUp(ctx, name, failing, err)
		}
		return false
	})
}

// setErr records the error partition i is retrying, or that it retries
// none.
func (r *Reactor) setErr(i int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs[i] = err
}

// giveUp records the event the partition fails on as skipped, and the
// partition at it, once WithGiveUpAfter's time has passed. The database
// decides: it skips the event only while the failure is recorded, which a
// pause, an operator's skip or another process passing the event forgets,
// and a skip takes turns with a pause (Store.SkipReaction), so that one
// that began before the reactor was paused does not move its partition
// after.
func (r *Reactor) giveUp(ctx context.Context, partition string, position uint64, err error) {
	// A trace of its own: nobody asked for it.
	ctx, end := r.app.telemetry.startRoot(ctx, "urdr.skip "+r.name, append(tracing.Reactor(partition), positionAttr(position))...)
	serr := r.app.engine.Store.SkipReaction(ctx, r.name, partition, position, giveUpActor)
	switch {
	case serr == nil:
		end(nil)
		slog.ErrorContext(ctx, "urdr: a reactor gave up on an event it kept failing on", "reactor", partition,
			"position", position, "after", r.giveUpAfter, "err", err)
	case errors.Is(serr, store.ErrNotFailing):
		// Another process, or an operator, skipped it or passed it, or
		// the reactor was paused.
		end(nil)
	default:
		end(serr)
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: giving up on an event failed; retrying it", "reactor", partition, "position", position, "err", serr)
		}
	}
}

// react runs the handlers of one event, in the trace of the command that
// appended it, returning what they scheduled and gave up on for the caller
// to store. An event of a stream type the reactor has no handler for is
// passed by, with no span and not counted as applied. A test
// (urdrtest.React) records the commands sent instead.
func (r *Reactor) react(ctx context.Context, rec store.Record, test *testReaction) (c *cause, err error) {
	if len(r.handlers[rec.Stream.Type]) == 0 {
		return &cause{reactor: r.name, position: rec.Position}, nil
	}
	t := r.app.telemetry
	who := reactorAttrs(r, r.partition(rec.Stream))
	ctx, links := continuing(ctx, rec.TraceContext)
	ctx, span := t.tracer.Start(ctx, "urdr.react "+r.name, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
		trace.WithAttributes(append(who, streamAttr(rec.Stream.String()), eventAttr(rec),
			attribute.Int64("urdr.position", int64(rec.Position)))...))
	defer func() {
		attrs := metric.WithAttributes(who...)
		if err != nil {
			fail(span, err)
			t.failed.Add(ctx, 1, attrs)
		} else {
			t.applied.Add(ctx, 1, attrs)
		}
		span.End()
	}()
	c = &cause{reactor: r.name, position: rec.Position, origin: following(rec), app: r.app, test: test}
	// A command run with ctx, sent or not, follows from the event.
	ctx = withOrigin(ctx, c.origin)
	for _, h := range r.handlers[rec.Stream.Type] {
		err := h(ctx, rec, c)
		if se := (skipError{}); errors.As(err, &se) {
			slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", r.name, "position", rec.Position, "err", se.err)
			if c.skipped == "" {
				c.skipped = se.err.Error()
			}
			continue
		}
		if err != nil {
			return nil, engine.ApplyError{Position: rec.Position, Err: fmt.Errorf("%s %s at position %d (%s version %d): %w", r.kind(), r.name, rec.Position, rec.Stream, rec.Version, err)}
		}
	}
	return c, nil
}

// testReaction is a reaction urdrtest.React runs: the commands it sent,
// the codes to reject commands with, by their message's full name, the
// steps the test gives as recorded, by name, and the names of the steps
// whose functions ran.
type testReaction struct {
	rejections map[string]connect.Code
	sent       []testreact.Sent
	recorded   map[string]testreact.Step
	// mu guards ran: a reaction may run steps at once.
	mu  sync.Mutex
	ran []string
}

// record records a command a reaction sent.
func (t *testReaction) record(command string, cmd proto.Message) error {
	data, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	t.sent = append(t.sent, testreact.Sent{Command: command, Data: data})
	return nil
}

// run records that a step's function ran.
func (t *testReaction) run(step string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ran = append(t.ran, step)
}

// rejection is the rejection the test gives a command, or nil.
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
		c, err := r.react(ctx, rec, test)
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
