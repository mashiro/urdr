package urdr

import (
	"context"
	"errors"
	"fmt"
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
// command, and does not call external services (it may run more than once).
// A *connect.Error keeps its code; any other error is FailedPrecondition.
type Decide[S State[S, E], E, C proto.Message] func(state S, ctx context.Context, cmd C) ([]E, error)

// Command runs one command message type C on streams with state S.
type Command[S any, C proto.Message] struct {
	app       *App
	name      string
	commandID func(C) string
	// streams returns the streams a message names.
	streams func(C) []store.StreamRef
	// fold builds the streams' state, each up to its version in upTo (all
	// events when upTo is nil; none for a version of 0 in it).
	fold func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, error)
	// decide runs the handler, returning each stream's encoded events.
	decide func(ctx context.Context, state S, cmd C) ([][]store.NewEvent, S, error)
	// snapshot stores the streams' snapshots after the command.
	snapshot func(ctx context.Context, refs []store.StreamRef, before, after []uint64, state S)
}

// Result is what a command did.
type Result[S any] struct {
	// Type and ID name the stream, e.g. "cart" and "42", as Envelope does;
	// the first stream's for a command on two streams.
	Type string
	ID   string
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
}

// WithCommandID names the message field holding the command's id: a command
// sent again with the same id is not run again and gets the first outcome.
// A command without an id is not deduplicated.
func WithCommandID[C proto.Message](field func(C) string) CommandOption[C] {
	return func(o *commandOptions[C]) { o.commandID = field }
}

// NewCommand binds a command message type to its stream, the field naming
// its stream id, and its handler. It panics when the message type is already
// bound: a message is one command.
func NewCommand[S State[S, E], E, C proto.Message](stream *Stream[S, E], id func(C) string, decide Decide[S, E, C], opts ...CommandOption[C]) *Command[S, C] {
	return newCommand(stream.app, opts, func(m C) []store.StreamRef { return []store.StreamRef{stream.ref(id(m))} },
		func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, error) {
			state, version, err := stream.foldAt(ctx, refs[0].ID, at(upTo, 0))
			return state, []uint64{version}, err
		},
		func(ctx context.Context, state S, cmd C) ([][]store.NewEvent, S, error) {
			events, err := decide(state, ctx, cmd)
			if err != nil {
				return nil, state, err
			}
			out, state, err := apply(stream, state, events)
			return [][]store.NewEvent{out}, state, err
		},
		func(ctx context.Context, refs []store.StreamRef, before, after []uint64, state S) {
			stream.snapshot(ctx, refs[0], before[0], after[0], state)
		})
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
			return nil, state, engine.InternalError{Err: err}
		}
		state = state.Apply(stream.current(e))
	}
	return out, state, nil
}

// newCommand binds a command message type C, whose streams' state is S.
func newCommand[S any, C proto.Message](app *App, opts []CommandOption[C], streams func(C) []store.StreamRef,
	fold func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, error),
	decide func(ctx context.Context, state S, cmd C) ([][]store.NewEvent, S, error),
	snapshot func(ctx context.Context, refs []store.StreamRef, before, after []uint64, state S)) *Command[S, C] {
	var zero C
	msg := zero.ProtoReflect().Type()
	app.register("binding " + string(msg.Descriptor().FullName()))
	var o commandOptions[C]
	for _, opt := range opts {
		opt(&o)
	}
	c := &Command[S, C]{
		app:      app,
		name:     string(msg.Descriptor().FullName()),
		streams:  streams,
		fold:     fold,
		decide:   decide,
		snapshot: snapshot,
	}
	if o.commandID != nil {
		c.commandID = o.commandID
	}
	// Lets Run send scheduled commands of this message type.
	ok := c.app.engine.Register(c.name, func(ctx context.Context, s store.Scheduled) error {
		ctx, span := c.app.telemetry.tracer.Start(continuing(ctx, s.TraceContext), "urdr.scheduled "+c.name,
			trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("urdr.command", c.name)))
		defer span.End()
		m := msg.New().Interface().(C)
		if err := proto.Unmarshal(s.Data, m); err != nil {
			fail(span, err)
			return engine.Failure(err)
		}
		_, err := c.execute(withOrigin(ctx, s.Origin), m, s.Key)
		if err != nil && !engine.IsDecision(connect.CodeOf(err)) {
			fail(span, err)
		}
		return err
	})
	if !ok {
		panic(fmt.Sprintf("urdr: %s is already bound to a command", c.name))
	}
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
	var key string
	if c.commandID != nil {
		if id := c.commandID(cmd); id != "" {
			key = appKey(id)
		}
	}
	return c.execute(ctx, cmd, key)
}

// Command ids live in two namespaces, so an application's ids can never
// take the ones derived for reactions.
func appKey(id string) string { return "app/" + id }

func reactionKey(reactor string, position uint64, n int) string {
	return fmt.Sprintf("reaction/%s/%d/%d", reactor, position, n)
}

// execute runs the command under a command id (none when key is empty).
func (c *Command[S, C]) execute(ctx context.Context, cmd C, key string) (_ Result[S], err error) {
	refs := c.streams(cmd)
	t := c.app.telemetry
	start := time.Now()
	ctx, span := t.tracer.Start(ctx, "urdr.command "+c.name, trace.WithAttributes(
		attribute.String("urdr.command", c.name), streamAttr(refs[0].String())))
	replayed := false
	defer func() {
		result := outcome(err)
		if replayed {
			result = "replayed"
		}
		span.SetAttributes(attribute.String("urdr.outcome", result))
		if err != nil && !engine.IsDecision(connect.CodeOf(err)) {
			fail(span, err)
		}
		span.End()
		attrs := metric.WithAttributes(attribute.String("urdr.command", c.name), attribute.String("urdr.outcome", result))
		t.commands.Add(ctx, 1, attrs)
		t.duration.Record(ctx, time.Since(start).Seconds(), attrs)
	}()
	for _, ref := range refs {
		if ref.ID == "" {
			return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type)
		}
	}
	if len(refs) == 2 && refs[0] == refs[1] {
		return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
	}
	if len(refs) == 2 {
		span.SetAttributes(attribute.String("urdr.stream.other", refs[1].String()))
	}
	meta := store.Metadata{Command: c.name, RunID: newRunID(), Origin: originFrom(ctx)}
	if meta.CorrelationID == "" {
		meta.CorrelationID = meta.RunID
	}
	res, err := engine.Execute(ctx, c.app.engine, engine.Command[S]{
		Streams:      refs,
		Name:         c.name,
		Key:          key,
		TraceContext: traceparent(ctx),
		Metadata:     meta,
		Fold: func(ctx context.Context, upTo []uint64) (S, []uint64, error) {
			return c.fold(ctx, refs, upTo)
		},
		Decide: func(ctx context.Context, state S) ([][]store.NewEvent, S, error) {
			return c.decide(ctx, state, cmd)
		},
		Inline: c.app.applyInline,
	})
	replayed = res.Replayed
	if err != nil {
		return Result[S]{}, err
	}
	span.SetAttributes(attribute.Int64("urdr.version", int64(res.Versions[0])), attribute.Int64("urdr.position", int64(res.Position)),
		attribute.Int("urdr.attempts", res.Attempts))
	c.snapshot(ctx, refs, res.Before, res.Versions, res.State)
	return Result[S]{Type: refs[0].Type, ID: refs[0].ID, Version: res.Versions[0], Versions: res.Versions, Position: res.Position, State: res.State}, nil
}

// Send runs the command on behalf of a reaction, with an id derived from
// the reaction's event: a retried reaction gets the first outcome. A
// rejection is the command's decision, returned as rejected with err nil,
// so the reaction decides what it means; err is an outage, a lost race or
// a cancellation, which the reaction returns to be retried.
func (c *Command[S, C]) Send(ctx context.Context, cause Cause, cmd C) (res Result[S], rejected *connect.Error, err error) {
	rc := cause.reaction()
	res, err = c.execute(withOrigin(ctx, rc.origin), cmd, rc.nextKey())
	if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
		return res, ce, nil
	}
	return res, nil, err
}

// ScheduleAt makes Run send the command at a time, on behalf of a request:
// id is the command's id (WithCommandID's namespace), under which the
// schedule and then the command's outcome are recorded, so that the same
// id scheduled again keeps the first schedule, and an id whose command
// already ran does not run it again. The events carry the actor and the
// correlation id of ctx. Unschedule cancels it. A command a reaction
// schedules uses Schedule, whose ids come from the event.
func (c *Command[S, C]) ScheduleAt(ctx context.Context, id string, at time.Time, cmd C) error {
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a scheduled command needs an id")
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return engine.Failure(err)
	}
	err = c.app.engine.Store.Schedule(ctx, nil, store.Scheduled{
		Key: appKey(id), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: originFrom(ctx),
	})
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Unschedule cancels what ScheduleAt scheduled under the id, if it has
// not run yet; it is not an error when nothing is scheduled.
func (c *Command[S, C]) Unschedule(ctx context.Context, id string) error {
	if err := c.app.engine.Store.Unschedule(ctx, appKey(id)); err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Schedule makes Run send the command at a time, on behalf of a reaction:
// the schedule is stored with the reaction's progress once the reaction
// ends (not if it fails), and the command carries an id derived from the
// reaction's event.
func (c *Command[S, C]) Schedule(ctx context.Context, cause Cause, at time.Time, cmd C) error {
	data, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	rc := cause.reaction()
	rc.scheduled = append(rc.scheduled, store.Scheduled{
		Key: rc.nextKey(), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: rc.origin,
	})
	return nil
}
