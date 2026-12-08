package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Decide is a command handler: it decides events from the state and the
// command, and does not call external services (it may run more than once;
// what it needs from outside, a Load loads once). A rejection is a
// *connect.Error, which keeps its code; any other error is Internal, a
// failure rather than a decision, and is not recorded under the command's
// id.
type Decide[S State[S, E], E, C proto.Message] func(state S, ctx context.Context, cmd C) ([]E, error)

// Load loads what a command's decision needs from outside its streams (an
// external service, another database, a projection's table, another
// stream's state), once per run of the command, before it is decided. It
// reads only: writing belongs in a reactor. A *connect.Error keeps its
// code; any other error is Unavailable, so a client may send the command
// again.
type Load[C proto.Message, I any] func(ctx context.Context, cmd C) (I, error)

// DecideWith is a command handler that also takes what its Load loaded. As
// Decide, it does not call external services (it may run more than once on
// the same input).
type DecideWith[S State[S, E], E, C proto.Message, I any] func(state S, ctx context.Context, cmd C, in I) ([]E, error)

// Command runs one command message type C on streams with state S.
type Command[S any, C proto.Message] struct {
	app       *App
	name      string
	spanName  string
	cmdAttr   attribute.KeyValue
	mAccepted metric.MeasurementOption
	mRejected metric.MeasurementOption
	mReplayed metric.MeasurementOption
	mDenied   metric.MeasurementOption
	mStale    metric.MeasurementOption
	commandID func(C) string
	authorize func(context.Context, C) *connect.Error
	// newID makes a stream id for a message naming none, or is nil.
	newID func() string
	// expected is the version a message expects its first stream at, or
	// is nil.
	expected func(C) uint64
	// streams returns the streams a message names.
	streams func(C) []store.StreamRef
	// fold builds the streams' state, each up to its version in upTo (all
	// events when upTo is nil; none for a version of 0 in it), from the
	// events the App keeps unless fresh (engine.Command's Fold).
	fold func(ctx context.Context, refs []store.StreamRef, upTo []uint64, fresh bool) (S, [2]uint64, bool, error)
	// kept are the command's stream types, in the order of its streams,
	// whose events the App keeps.
	kept []keptStream
	// appendedOne is the pre-bound Appended callback for single-stream
	// commands, avoiding a per-command closure.
	appendedOne func([]store.Record)
	// load loads the handler's input, or is nil for a handler without
	// one (which gets the input's zero value).
	load func(ctx context.Context, cmd C) (any, error)
	// decide runs the handler on the input load loaded, returning each
	// stream's encoded events.
	decide func(ctx context.Context, state S, cmd C, in any) ([2][]store.NewEvent, S, error)
	// snapshot stores the streams' snapshots after the command.
	snapshot func(ctx context.Context, refs []store.StreamRef, before [2]uint64, after []uint64, state S)
}

// keptStream is a stream type, for keeping its events in memory.
type keptStream interface {
	seed(id string)
	appended(ref store.StreamRef, records []store.Record)
}

// Result is what a command did.
type Result[S any] struct {
	// Type and ID name the stream, e.g. "cart" and "42", as Envelope does;
	// the first stream's for a command on two streams.
	Type string
	ID   string
	// IDs is each stream's id, in the command's order: one for a command on
	// one stream, two for one on two, with the ids WithNewID made.
	IDs []string
	// Version is the stream's version after the command.
	Version uint64
	// Versions is each stream's version after the command, in the
	// command's order: one for a command on one stream, two for one on two.
	Versions []uint64
	// Position is the global position of the command's last event, or 0
	// when it appended none.
	Position uint64
	// State is the stream's state after the command.
	State S
}

// CommandOption configures a command whose message is C.
type CommandOption[C proto.Message] func(*commandOptions[C])

type commandOptions[C proto.Message] struct {
	commandID func(C) string
	authorize func(context.Context, C) *connect.Error
	newID     func() string
	expected  func(C) uint64
}

// WithCommandID names the message field holding the command's id: a command
// sent again with the same id is not run again and gets the first outcome.
// A command without an id is not deduplicated.
func WithCommandID[C proto.Message](field func(C) string) CommandOption[C] {
	return func(o *commandOptions[C]) { o.commandID = field }
}

// WithAuthorization checks the caller before the command runs: check
// returns nil to allow it, or the error to return, whose code tells a
// denial (PermissionDenied, a decision) from an outage (Unavailable). It
// reads only; state-dependent business rules still belong in Decide.
//
// For Execute it runs on every attempt, also before a recorded outcome is
// replayed, and its error is not recorded as the command's outcome, so a
// later authorized attempt may run. ScheduleAt checks it before
// scheduling, too. For Send and a scheduled execution it runs once, as
// Load does: a denial is recorded, so a retried reaction or the same id
// scheduled again gets it instead of running the command. Authentication
// and the authorization policy remain the application's.
func WithAuthorization[C proto.Message](check func(context.Context, C) *connect.Error) CommandOption[C] {
	if check == nil {
		panic("urdr: WithAuthorization requires a check")
	}
	return func(o *commandOptions[C]) { o.authorize = check }
}

// WithNewID makes the command create a stream when its message names no
// stream id (an empty one): newID, e.g. NewID, makes the id, which Result
// reports. A command sent again with the same command id (WithCommandID)
// gets the stream it created the first time; without a command id, each
// run creates a stream.
func WithNewID[C proto.Message](newID func() string) CommandOption[C] {
	return func(o *commandOptions[C]) { o.newID = newID }
}

// WithExpectedVersion names the message field holding the version the
// client expects the stream at, e.g. the version it read (StateQuery's
// WithResponseVersion) or a command returned (Result.Version): when the
// stream is at another version, someone else changed it meanwhile, and the
// command is Aborted without being decided (its Load and authorization
// still run), so that an edit does not overwrite one the client has not
// seen. A version of 0 sets no expectation. For a command on two streams,
// it is the first stream's version. A command sent again with its command
// id (WithCommandID) after it ran gets its outcome, as any command does;
// an Aborted one is not recorded, so it can be sent again with the version
// the client reads then. A command a reaction sends (Send) or one
// scheduled cannot change its message, so for them the stale version is
// a decision instead: FailedPrecondition, recorded, and Send's rejected.
func WithExpectedVersion[C proto.Message](field func(C) uint64) CommandOption[C] {
	if field == nil {
		panic("urdr: WithExpectedVersion requires a field")
	}
	return func(o *commandOptions[C]) { o.expected = field }
}

// NewID returns a new stream id: a UUIDv7, which sorts by creation time.
func NewID() string {
	return newRunID()
}

// NewCommand binds a command message type to its stream, the field naming
// its stream id, and its handler. It panics when the message type is already
// bound: a message is one command.
func NewCommand[S State[S, E], E, C proto.Message](stream *Stream[S, E], id func(C) string, decide Decide[S, E, C], opts ...CommandOption[C]) *Command[S, C] {
	return NewCommandWith(stream, id, nil, func(state S, ctx context.Context, cmd C, _ struct{}) ([]E, error) {
		return decide(state, ctx, cmd)
	}, opts...)
}

// NewCommandWith is NewCommand for a handler that needs an input from
// outside its stream: load loads it once per run of the command, before the
// handler is decided, and the handler gets it as its last argument.
func NewCommandWith[S State[S, E], E, C proto.Message, I any](stream *Stream[S, E], id func(C) string, load Load[C, I], decide DecideWith[S, E, C, I], opts ...CommandOption[C]) *Command[S, C] {
	return newCommand(stream.app, opts, []string{stream.typ}, []keptStream{stream}, func(m C) []store.StreamRef { return []store.StreamRef{stream.ref(id(m))} },
		func(ctx context.Context, refs []store.StreamRef, upTo []uint64, fresh bool) (S, [2]uint64, bool, error) {
			state, version, cached, err := stream.foldAt(ctx, refs[0].ID, at(upTo, 0), fresh)
			return state, [2]uint64{version}, cached, err
		},
		loader(load),
		func(ctx context.Context, state S, cmd C, in any) ([2][]store.NewEvent, S, error) {
			// The zero value when there is no load.
			input, _ := in.(I)
			events, err := decide(state, ctx, cmd, input)
			if err != nil {
				return [2][]store.NewEvent{}, state, err
			}
			out, state, err := apply(stream, state, events)
			return [2][]store.NewEvent{out}, state, err
		},
		func(ctx context.Context, refs []store.StreamRef, before [2]uint64, after []uint64, state S) {
			stream.snapshot(ctx, refs[0], before[0], after[0], state)
		})
}

// loader is load, untyped, or nil when there is none; a load error that
// is not a *connect.Error is Unavailable, with the error as its cause.
func loader[C proto.Message, I any](load Load[C, I]) func(ctx context.Context, cmd C) (any, error) {
	if load == nil {
		return nil
	}
	return func(ctx context.Context, cmd C) (any, error) {
		in, err := load(ctx, cmd)
		if err != nil {
			if ce := new(connect.Error); errors.As(err, &ce) {
				return nil, err
			}
			if _, ok := engine.ContextCode(err); ok {
				return nil, err
			}
			return nil, connect.NewError(connect.CodeUnavailable, "the command's input could not be loaded").WithCause(err)
		}
		return in, nil
	}
}

// at returns the version at i in upTo, or 0 (every event) when upTo is nil;
// an absent version is noVersion.
func at(upTo []uint64, i int) uint64 {
	if upTo == nil {
		return 0
	}
	if upTo[i] == 0 {
		return noVersion
	}
	return upTo[i]
}

// apply encodes events and applies them to the state.
func apply[S State[S, E], E proto.Message](stream *Stream[S, E], state S, events []E) ([]store.NewEvent, S, error) {
	out := make([]store.NewEvent, len(events))
	for i, e := range events {
		var err error
		if out[i], err = stream.encode(e); err != nil {
			return nil, state, err
		}
		cur := stream.current(e)
		out[i].Decoded = cur
		state = state.Apply(cur)
	}
	return out, state, nil
}

// newCommand binds a command message type C, whose streams, of the types,
// have the state S.
func newCommand[S any, C proto.Message](app *App, opts []CommandOption[C], types []string, kept []keptStream, streams func(C) []store.StreamRef,
	fold func(ctx context.Context, refs []store.StreamRef, upTo []uint64, fresh bool) (S, [2]uint64, bool, error),
	load func(ctx context.Context, cmd C) (any, error),
	decide func(ctx context.Context, state S, cmd C, in any) ([2][]store.NewEvent, S, error),
	snapshot func(ctx context.Context, refs []store.StreamRef, before [2]uint64, after []uint64, state S)) *Command[S, C] {
	var zero C
	msg := zero.ProtoReflect().Type()
	app.register("binding " + string(msg.Descriptor().FullName()))
	var o commandOptions[C]
	for _, opt := range opts {
		opt(&o)
	}
	name := string(msg.Descriptor().FullName())
	cmdAttr := attribute.String("urdr.command", name)
	optFor := func(res string) metric.MeasurementOption {
		return metric.WithAttributeSet(attribute.NewSet(cmdAttr, attribute.String("urdr.outcome", res)))
	}
	c := &Command[S, C]{
		app:       app,
		name:      name,
		spanName:  "urdr.command " + name,
		cmdAttr:   cmdAttr,
		mAccepted: optFor("accepted"),
		mRejected: optFor("rejected"),
		mReplayed: optFor("replayed"),
		mDenied:   optFor("denied"),
		mStale:    optFor("stale"),
		newID:     o.newID,
		expected:  o.expected,
		authorize: o.authorize,
		streams:   streams,
		fold:      fold,
		kept:      kept,
		load:      load,
		decide:    decide,
		snapshot:  snapshot,
	}
	if o.commandID != nil {
		c.commandID = o.commandID
	}
	if len(kept) == 1 {
		k0 := kept[0]
		c.appendedOne = func(records []store.Record) {
			if len(records) > 0 {
				k0.appended(records[0].Stream, records)
			}
		}
	}
	// Lets Run send scheduled commands of this message type.
	ok := c.app.engine.Register(c.name, func(ctx context.Context, s store.Scheduled) (context.Context, error) {
		ctx, links := continuing(ctx, s.TraceContext)
		ctx, span := c.app.telemetry.tracer.Start(ctx, "urdr.scheduled "+c.name, trace.WithLinks(links...),
			trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("urdr.command", c.name)))
		defer span.End()
		m := msg.New().Interface().(C)
		if err := proto.Unmarshal(s.Data, m); err != nil {
			fail(span, err)
			return ctx, engine.Failure(err)
		}
		_, err := c.execute(withOrigin(ctx, s.Origin), m, s.Key, true, nil)
		if err != nil && !engine.IsDecision(connect.CodeOf(err)) {
			fail(span, err)
		}
		return ctx, err
	})
	if !ok {
		panic(fmt.Sprintf("urdr: %s is already bound to a command", c.name))
	}
	c.app.commands[c.name] = boundCommand{msg: msg, streamTypes: slices.Compact(types)}
	return c
}

// Handler serves a command RPC: the method a generated Connect service
// interface asks for.
type Handler[C, R proto.Message] func(ctx context.Context, req C) (R, error)

// Respond makes a command an RPC: it runs the command and builds the RPC's
// own response message from what it did.
func Respond[S any, C, R proto.Message](c *Command[S, C], respond func(Result[S]) R) Handler[C, R] {
	return func(ctx context.Context, req C) (R, error) {
		res, err := c.Execute(ctx, req)
		if err != nil {
			var zero R
			return zero, err
		}
		return respond(res), nil
	}
}

// Execute runs the command and returns what it did.
func (c *Command[S, C]) Execute(ctx context.Context, cmd C) (Result[S], error) {
	return c.ExecuteWith(ctx, cmd, nil)
}

// ExecuteWith runs the command as Execute does, and also, in the
// transaction that appends its events and before it commits, runs also
// with the transaction and what the command did (Position is 0 when it
// decided no event), for the application's own writes that must commit
// with the command, or not at all: a row the command's caller keeps, such
// as an order of a web framework's models. Its error rolls the
// transaction back, and ExecuteWith returns it as it is, recording no
// outcome. It runs once, after the inline projections, and not at all when
// the command is rejected or replays the outcome recorded for its command
// id. Another command appending to the same streams waits for it, so keep
// it short; a command that decides no event holds nothing, and its result
// may be stale by then. A nil also is Execute.
func (c *Command[S, C]) ExecuteWith(ctx context.Context, cmd C, also func(ctx context.Context, tx *sql.Tx, res Result[S]) error) (Result[S], error) {
	var key string
	if c.commandID != nil {
		if id := c.commandID(cmd); id != "" {
			key = appKey(id)
		}
	}
	return c.execute(ctx, cmd, key, false, also)
}

// Command ids live in two namespaces, so an application's ids can never
// take the ones derived for reactions.
func appKey(id string) string { return "app/" + id }

func reactionKey(reactor string, position uint64, n int) string {
	return fmt.Sprintf("reaction/%s/%d/%d", reactor, position, n)
}

func (c *Command[S, C]) metricAttr(result string) metric.MeasurementOption {
	switch result {
	case "accepted":
		return c.mAccepted
	case "rejected":
		return c.mRejected
	case "replayed":
		return c.mReplayed
	case "denied":
		return c.mDenied
	case "stale":
		return c.mStale
	default:
		return metric.WithAttributes(c.cmdAttr, attribute.String("urdr.outcome", result))
	}
}

// execute runs the command under a command id (none when key is empty).
// With authorizeOnce, the authorization check runs only when there is no
// recorded outcome, as Load does, and a denial is recorded; otherwise it
// runs before a recorded outcome is replayed, and a denial is not recorded.
func (c *Command[S, C]) execute(ctx context.Context, cmd C, key string, authorizeOnce bool, also func(context.Context, *sql.Tx, Result[S]) error) (_ Result[S], err error) {
	refs := c.streams(cmd)
	var generated [2]bool
	for i, ref := range refs {
		if ref.ID != "" {
			continue
		}
		if c.newID == nil {
			return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type)
		}
		refs[i].ID = c.newID()
		generated[i] = true
		// A new id: the stream has no event to read.
		c.kept[i].seed(refs[i].ID)
	}
	t := c.app.telemetry
	start := time.Now()
	ctx, span := t.tracer.Start(ctx, c.spanName)
	recording := span.IsRecording()
	if recording {
		if len(refs) == 2 {
			span.SetAttributes(c.cmdAttr, streamAttr(refs[0].String()), attribute.String("urdr.stream.other", refs[1].String()))
		} else {
			span.SetAttributes(c.cmdAttr, streamAttr(refs[0].String()))
		}
	}
	replayed, denied, stale := false, false, false
	defer func() {
		result := outcome(err)
		switch {
		case replayed:
			result = "replayed"
		case denied && engine.IsDecision(connect.CodeOf(err)):
			result = "denied"
		case stale:
			result = "stale"
		}
		if recording {
			span.SetAttributes(attribute.String("urdr.outcome", result))
			if err != nil && !stale && !engine.IsDecision(connect.CodeOf(err)) {
				fail(span, err)
			}
		}
		span.End()
		attrs := c.metricAttr(result)
		t.commands.Add(ctx, 1, attrs)
		t.duration.Record(ctx, time.Since(start).Seconds(), attrs)
	}()
	if len(refs) == 2 && refs[0] == refs[1] {
		return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
	}
	if !authorizeOnce && c.authorize != nil {
		if err := c.authorized(ctx, cmd); err != nil {
			denied = true
			return Result[S]{}, err
		}
	}
	meta := store.Metadata{Command: c.name, RunID: newRunID(), Origin: originFrom(ctx)}
	if meta.CorrelationID == "" {
		meta.CorrelationID = meta.RunID
	}
	var expected uint64
	if c.expected != nil {
		expected = c.expected(cmd)
	}
	// Something to do before deciding, which a command run again with its
	// id does not do: it reads the recorded outcome first, while one with
	// nothing to prepare learns of it from its append.
	var prepare func(context.Context) (any, error)
	if (authorizeOnce && c.authorize != nil) || c.load != nil {
		prepare = func(ctx context.Context) (in any, err error) {
			if authorizeOnce && c.authorize != nil {
				if err := c.authorized(ctx, cmd); err != nil {
					denied = true
					return nil, err
				}
			}
			if c.load != nil {
				in, err = c.load(ctx, cmd)
			}
			return in, err
		}
	}
	var appended func([]store.Record)
	if c.app.cache != nil {
		if c.appendedOne != nil {
			appended = c.appendedOne
		} else {
			appended = func(records []store.Record) {
				for i, ref := range refs {
					from := slices.IndexFunc(records, func(r store.Record) bool { return r.Stream == ref })
					if from < 0 {
						continue
					}
					to := from + 1
					for to < len(records) && records[to].Stream == ref {
						to++
					}
					c.kept[i].appended(ref, records[from:to])
				}
			}
		}
	}
	res, err := engine.Execute(ctx, c.app.engine, engine.Command[S, C]{
		Streams:      refs,
		Expected:     expected,
		StaleDecides: authorizeOnce,
		Name:         c.name,
		Key:          key,
		Cmd:          cmd,
		Generated:    generated,
		TraceContext: traceparent(ctx),
		Metadata:     meta,
		Prepare:      prepare,
		Fold:         c.fold,
		Appended:     appended,
		Decide:       c.decide,
		Inline:       c.app.inline(refs),
		Also:         c.also(also),
	})
	replayed, stale = res.Replayed, res.Stale
	if err != nil {
		return Result[S]{}, err
	}
	refs = res.Streams
	if recording {
		if generated[0] {
			span.SetAttributes(streamAttr(refs[0].String()))
		}
		if len(refs) == 2 && generated[1] {
			span.SetAttributes(attribute.String("urdr.stream.other", refs[1].String()))
		}
		span.SetAttributes(attribute.Int64("urdr.version", int64(res.Versions[0])), attribute.Int64("urdr.position", int64(res.Position)),
			attribute.Int("urdr.attempts", res.Attempts), attribute.Bool("urdr.cached", res.Cached))
	}
	c.snapshot(ctx, refs, res.Before, res.Versions, res.State)
	return result(res), nil
}

// result is what the command did, from what the engine did.
func result[S any](res engine.Result[S]) Result[S] {
	refs := res.Streams
	ids := make([]string, len(refs))
	for i, r := range refs {
		ids[i] = r.ID
	}
	return Result[S]{Type: refs[0].Type, ID: refs[0].ID, IDs: ids, Version: res.Versions[0], Versions: res.Versions, Position: res.Position, State: res.State}
}

// also turns ExecuteWith's function into the engine's, or nil.
func (c *Command[S, C]) also(also func(context.Context, *sql.Tx, Result[S]) error) func(context.Context, *sql.Tx, engine.Result[S]) error {
	if also == nil {
		return nil
	}
	return func(ctx context.Context, tx *sql.Tx, res engine.Result[S]) error {
		return also(ctx, tx, result(res))
	}
}

// authorized runs the command's authorization check, if it has one.
func (c *Command[S, C]) authorized(ctx context.Context, cmd C) error {
	if c.authorize == nil {
		return nil
	}
	if ce := c.authorize(ctx, cmd); ce != nil {
		return ce
	}
	return nil
}

// Send runs the command on behalf of a reaction, with an id derived from
// the reaction's event: a retried reaction gets the first outcome. A
// rejection is the command's decision, returned as rejected with err nil,
// so the reaction decides what it means; err is an outage, a lost race, a
// cancellation or an error from the command's handler that is not a
// *connect.Error (Internal), which the reaction returns to be retried.
// A reaction sends its commands outside its steps: Send fails with the
// context of a step's function (Step).
func (c *Command[S, C]) Send(ctx context.Context, cause Cause, cmd C) (res Result[S], rejected *connect.Error, err error) {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Send"); err != nil {
		return Result[S]{}, nil, err
	}
	if rc.test != nil {
		rc.nextKey()
		return c.sendInTest(withOrigin(ctx, rc.origin), rc.test, cmd)
	}
	res, err = c.execute(withOrigin(ctx, rc.origin), cmd, rc.nextKey(), true, nil)
	if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
		return res, ce, nil
	}
	return res, nil, err
}

// sendInTest is Send in a reaction urdrtest.React runs: it records the
// command instead of running it, rejecting it as running it would before
// deciding (a stream id missing or named twice, a denial by
// WithAuthorization) or as the test says. An accepted command's result
// names the streams, with the ids WithNewID made; their versions, the
// position and the state are zero.
func (c *Command[S, C]) sendInTest(ctx context.Context, test *testReaction, cmd C) (res Result[S], rejected *connect.Error, err error) {
	refs := c.streams(cmd)
	for i, ref := range refs {
		if ref.ID == "" && c.newID != nil {
			refs[i].ID = c.newID()
		}
		res.IDs = append(res.IDs, refs[i].ID)
	}
	res.Type, res.ID = refs[0].Type, refs[0].ID
	if err := test.record(c.name, cmd); err != nil {
		return Result[S]{}, nil, err
	}
	for _, ref := range refs {
		if ref.ID == "" {
			return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type), nil
		}
	}
	if len(refs) == 2 && refs[0] == refs[1] {
		return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0]), nil
	}
	if err := c.authorized(ctx, cmd); err != nil {
		if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
			return Result[S]{}, ce, nil
		}
		return Result[S]{}, nil, err
	}
	if rejected := test.rejection(c.name); rejected != nil {
		return Result[S]{}, rejected, nil
	}
	return res, nil, nil
}

// ScheduleAt makes Run send the command at a time, on behalf of a request:
// id is the command's id (WithCommandID's namespace), under which the
// schedule and then the command's outcome are recorded, so that the same
// id scheduled again keeps the first schedule, and an id whose command
// already ran does not run it again. The events carry the actor and the
// correlation id of ctx. The authorization check (WithAuthorization)
// runs on ctx before scheduling and again when the command runs, where a
// denial is recorded as the id's outcome.
// Unschedule cancels it. A reaction sets a timer with Schedule instead,
// which Cancel cancels.
func (c *Command[S, C]) ScheduleAt(ctx context.Context, id string, at time.Time, cmd C) error {
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a scheduled command needs an id")
	}
	if err := c.authorized(ctx, cmd); err != nil {
		return err
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return engine.Failure(err)
	}
	err = c.app.engine.Store.Schedule(ctx, store.Scheduled{
		Key: appKey(id), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: originFrom(ctx),
	})
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Unschedule cancels what ScheduleAt scheduled under the id, if it has
// not run yet; it is not an error when nothing is scheduled. A run already
// started finishes and is not tried again if it fails; it leaves alone
// what ScheduleAt schedules under the id after Unschedule.
func (c *Command[S, C]) Unschedule(ctx context.Context, id string) error {
	if err := c.app.engine.Store.Unschedule(ctx, appKey(id)); err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Schedule sets the reactor's timer named by id to send the command at a
// time, on behalf of a reaction, in place of what the timer was set to
// send if it has not sent it yet. The timer is one of the reactor's, with
// the command's message type, whatever the reactor's partitions: the same
// id names another timer for another reactor or command. The change is
// stored with the reaction's progress once the reaction ends (not if it
// fails), and the command carries an id derived from the reaction's event,
// so a timer that sent its command, or was canceled, can be set again by a
// later event's reaction. A change from an event that reactors read
// before the one of the timer's last change (one at an earlier position,
// or on PostgreSQL in an earlier transaction), or the same event again,
// is ignored, so
// reacting to events again does not undo later changes; within one
// reaction the last change wins. A command the timer already started to
// send is not stopped. As Send, it fails with the context of a step's
// function.
func (c *Command[S, C]) Schedule(ctx context.Context, cause Cause, id string, at time.Time, cmd C) error {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Schedule"); err != nil {
		return err
	}
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a timer needs an id")
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	rc.changeTimer(c.name, id, &store.Scheduled{
		Key: rc.nextKey(), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: rc.origin,
	})
	return nil
}

// Cancel cancels the reactor's timer that Schedule set under id, on behalf
// of a reaction, if it has not sent its command yet; it is not an error
// when the timer is not set. As with Schedule, the cancellation is stored
// with the reaction's progress, the last change in a reaction wins, and
// one from an event read before the one of the timer's last change, or
// the same event again, is ignored. A command the timer already started to send is not stopped,
// and what it did is not undone, but it is not tried again if it fails.
// As Send, it fails with the context of a step's function.
func (c *Command[S, C]) Cancel(ctx context.Context, cause Cause, id string) error {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Cancel"); err != nil {
		return err
	}
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a timer needs an id")
	}
	rc.changeTimer(c.name, id, nil)
	return nil
}
