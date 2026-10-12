package urdr

import (
	"context"
	"fmt"
	"time"

	"connectrpc.com/connect"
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
	app    *App
	typ    string
	name   string
	id     func(*M) string
	encode func(*M) ([]byte, error)
	fold   func(ctx context.Context, id string, upTo uint64) (S, uint64, error)
	decide func(ctx context.Context, state S, cmd *M) ([]store.NewEvent, S, error)
}

// Result is what a command did.
type Result[S any] struct {
	// StreamID is the stream's name, e.g. "cart-42".
	StreamID string
	// Version is the stream's version after the command.
	Version uint64
	// Position is the global position of the command's last event, or 0
	// when it appended none.
	Position uint64
	// State is the stream's state after the command.
	State S
}

// IdempotencyKeyHeader carries a command's id; a command sent again with the
// same key gets the first outcome.
const IdempotencyKeyHeader = engine.IdempotencyKeyHeader

// NewCommand binds a command message type to its stream, the field naming
// its stream id, and its handler.
func NewCommand[S State[S, E], E proto.Message, M any, C interface {
	*M
	proto.Message
}](stream *Stream[S, E], id func(C) string, decide Decide[S, E, C]) *Command[S, M] {
	c := &Command[S, M]{
		app:    stream.app,
		typ:    stream.typ,
		name:   string(C(new(M)).ProtoReflect().Descriptor().FullName()),
		id:     func(m *M) string { return id(C(m)) },
		encode: func(m *M) ([]byte, error) { return proto.Marshal(C(m)) },
		fold:   stream.fold,
		decide: func(ctx context.Context, state S, cmd *M) ([]store.NewEvent, S, error) {
			events, err := decide(state, ctx, C(cmd))
			if err != nil {
				return nil, state, err
			}
			out := make([]store.NewEvent, len(events))
			for i, e := range events {
				if out[i], err = stream.encode(e); err != nil {
					return nil, state, engine.InternalError{Err: err}
				}
				state = state.Apply(e)
			}
			return out, state, nil
		},
	}
	// Lets Run send scheduled commands of this message type.
	c.app.engine.Register(c.name, func(ctx context.Context, key string, data []byte) error {
		m := new(M)
		if err := proto.Unmarshal(data, C(m)); err != nil {
			return engine.Internal(err)
		}
		req := connect.NewRequest(m)
		req.Header().Set(IdempotencyKeyHeader, key)
		_, err := c.Execute(ctx, req)
		return err
	})
	return c
}

// Handler serves a command RPC: the method a generated Connect service
// interface asks for.
type Handler[M, R any] func(ctx context.Context, req *connect.Request[M]) (*connect.Response[R], error)

// Respond makes a command an RPC: it runs the command and builds the RPC's
// own response message from what it did.
func Respond[S, M, R any](c *Command[S, M], respond func(Result[S]) *R) Handler[M, R] {
	return func(ctx context.Context, req *connect.Request[M]) (*connect.Response[R], error) {
		res, err := c.Execute(ctx, req)
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(respond(res)), nil
	}
}

// Execute runs the command and returns what it did.
func (c *Command[S, M]) Execute(ctx context.Context, req *connect.Request[M]) (Result[S], error) {
	ref := store.StreamRef{Type: c.typ, ID: c.id(req.Msg)}
	res, err := engine.Execute(ctx, c.app.engine, engine.Command[S]{
		Stream: ref,
		Name:   c.name,
		Key:    req.Header().Get(IdempotencyKeyHeader),
		Fold: func(ctx context.Context, upTo uint64) (S, uint64, error) {
			return c.fold(ctx, ref.ID, upTo)
		},
		Decide: func(ctx context.Context, state S) ([]store.NewEvent, S, error) {
			return c.decide(ctx, state, req.Msg)
		},
		Inline: c.app.applyInline(c.typ),
	})
	if err != nil {
		return Result[S]{}, err
	}
	return Result[S]{StreamID: ref.String(), Version: res.Version, Position: res.Position, State: res.State}, nil
}

// Send runs the command on behalf of a reaction, with an id derived from
// the reaction's event: a retried reaction gets the first outcome.
func (c *Command[S, M]) Send(ctx context.Context, cause Cause, msg *M) (Result[S], error) {
	req := connect.NewRequest(msg)
	req.Header().Set(IdempotencyKeyHeader, cause.reaction().nextKey())
	return c.Execute(ctx, req)
}

// Schedule makes Run send the command at a time, on behalf of a reaction:
// the schedule is stored with the reaction, and the command carries an id
// derived from the reaction's event. It fails when the message type is bound
// to more than one Command, since Run could not tell which to run.
func (c *Command[S, M]) Schedule(ctx context.Context, cause Cause, at time.Time, msg *M) error {
	if !c.app.engine.Schedulable(c.name) {
		return fmt.Errorf("urdr: %s is bound to more than one command, so it cannot be scheduled", c.name)
	}
	data, err := c.encode(msg)
	if err != nil {
		return err
	}
	rc := cause.reaction()
	return c.app.engine.Store.Schedule(ctx, rc.tx, store.Scheduled{Key: rc.nextKey(), Command: c.name, Data: data, Due: at})
}
