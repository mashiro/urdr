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

// Command runs one command message type M on streams with state S.
type Command[S, M any] struct {
	app       *App
	name      string
	commandID func(*M) string
	encode    func(*M) ([]byte, error)
	// streams returns the streams a message names.
	streams func(*M) []store.StreamRef
	// fold builds the streams' state, each up to its version in upTo (all
	// events when upTo is nil; none for a version of 0 in it).
	fold func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, error)
	// decide runs the handler, returning each stream's encoded events.
	decide func(ctx context.Context, state S, cmd *M) ([][]store.NewEvent, S, error)
	// snapshot stores the streams' snapshots after the command.
	snapshot func(ctx context.Context, refs []store.StreamRef, before, after []uint64, state S)
}

// Result is what a command did.
type Result[S any] struct {
	// StreamID is the stream's name, e.g. "cart-42"; the first stream's for
	// a command on two streams.
	StreamID string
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

// CommandID names the message field holding the command's id: a command
// sent again with the same id is not run again and gets the first outcome.
// A command without an id is not deduplicated.
func CommandID[C proto.Message](field func(C) string) CommandOption[C] {
	return func(o *commandOptions[C]) { o.commandID = field }
}

// NewCommand binds a command message type to its stream, the field naming
// its stream id, and its handler. It panics when the message type is already
// bound: a message is one command.
func NewCommand[S State[S, E], E proto.Message, M any, C interface {
	*M
	proto.Message
}](stream *Stream[S, E], id func(C) string, decide Decide[S, E, C], opts ...CommandOption[C]) *Command[S, M] {
	return newCommand(stream.app, opts, func(m *M) []store.StreamRef { return []store.StreamRef{stream.ref(id(C(m)))} },
		func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, error) {
			state, version, err := stream.foldAt(ctx, refs[0].ID, at(upTo, 0))
			return state, []uint64{version}, err
		},
		func(ctx context.Context, state S, cmd *M) ([][]store.NewEvent, S, error) {
			events, err := decide(state, ctx, C(cmd))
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

// newCommand binds a command message type M, whose streams' state is S.
func newCommand[S, M any, C interface {
	*M
	proto.Message
}](app *App, opts []CommandOption[C], streams func(*M) []store.StreamRef,
	fold func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, error),
	decide func(ctx context.Context, state S, cmd *M) ([][]store.NewEvent, S, error),
	snapshot func(ctx context.Context, refs []store.StreamRef, before, after []uint64, state S)) *Command[S, M] {
	var o commandOptions[C]
	for _, opt := range opts {
		opt(&o)
	}
	c := &Command[S, M]{
		app:      app,
		name:     string(C(new(M)).ProtoReflect().Descriptor().FullName()),
		encode:   func(m *M) ([]byte, error) { return proto.Marshal(C(m)) },
		streams:  streams,
		fold:     fold,
		decide:   decide,
		snapshot: snapshot,
	}
	if o.commandID != nil {
		c.commandID = func(m *M) string { return o.commandID(C(m)) }
	}
	// Lets Run send scheduled commands of this message type.
	ok := c.app.engine.Register(c.name, func(ctx context.Context, s store.Scheduled) error {
		ctx, span := c.app.telemetry.tracer.Start(continuing(ctx, s.TraceContext), "urdr.scheduled "+c.name,
			trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("urdr.command", c.name)))
		defer span.End()
		m := new(M)
		if err := proto.Unmarshal(s.Data, C(m)); err != nil {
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
type Handler[M, R any] func(ctx context.Context, req *M) (*R, error)

// Respond makes a command an RPC: it runs the command and builds the RPC's
// own response message from what it did.
func Respond[S, M, R any](c *Command[S, M], respond func(Result[S]) *R) Handler[M, R] {
	return func(ctx context.Context, req *M) (*R, error) {
		res, err := c.Execute(ctx, req)
		if err != nil {
			return nil, err
		}
		return respond(res), nil
	}
}

// Execute runs the command and returns what it did.
func (c *Command[S, M]) Execute(ctx context.Context, cmd *M) (Result[S], error) {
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
func (c *Command[S, M]) execute(ctx context.Context, cmd *M, key string) (_ Result[S], err error) {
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
	return Result[S]{StreamID: refs[0].String(), Version: res.Versions[0], Versions: res.Versions, Position: res.Position, State: res.State}, nil
}

// Send runs the command on behalf of a reaction, with an id derived from
// the reaction's event: a retried reaction gets the first outcome. A
// rejection is the command's decision, returned as rejected with err nil,
// so the reaction decides what it means; err is an outage, a lost race or
// a cancellation, which the reaction returns to be retried.
func (c *Command[S, M]) Send(ctx context.Context, cause Cause, cmd *M) (res Result[S], rejected *connect.Error, err error) {
	rc := cause.reaction()
	res, err = c.execute(withOrigin(ctx, rc.origin), cmd, rc.nextKey())
	if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
		return res, ce, nil
	}
	return res, nil, err
}

// Schedule makes Run send the command at a time, on behalf of a reaction:
// the schedule is stored with the reaction's progress once the reaction
// ends (not if it fails), and the command carries an id derived from the
// reaction's event.
func (c *Command[S, M]) Schedule(ctx context.Context, cause Cause, at time.Time, cmd *M) error {
	data, err := c.encode(cmd)
	if err != nil {
		return err
	}
	rc := cause.reaction()
	rc.scheduled = append(rc.scheduled, store.Scheduled{
		Key: rc.nextKey(), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: rc.origin,
	})
	return nil
}
