package urdr

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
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
	decide func(ctx context.Context, state S, cmd *M) ([]NewEvent, S, error)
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
const IdempotencyKeyHeader = "Idempotency-Key"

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
		decide: func(ctx context.Context, state S, cmd *M) ([]NewEvent, S, error) {
			events, err := decide(state, ctx, C(cmd))
			if err != nil {
				return nil, state, err
			}
			out := make([]NewEvent, len(events))
			for i, e := range events {
				if out[i], err = stream.encode(e); err != nil {
					return nil, state, internalError{err}
				}
				state = state.Apply(e)
			}
			return out, state, nil
		},
	}
	c.register(func(data []byte) (*M, error) {
		m := new(M)
		return m, proto.Unmarshal(data, C(m))
	})
	return c
}

// register lets scheduled commands of this message type run, unless the
// type is bound more than once.
func (c *Command[S, M]) register(decode func([]byte) (*M, error)) {
	if _, bound := c.app.commands[c.name]; bound {
		c.app.commands[c.name] = nil
		return
	}
	c.app.commands[c.name] = func(ctx context.Context, key string, data []byte) error {
		msg, err := decode(data)
		if err != nil {
			return internal(err)
		}
		req := connect.NewRequest(msg)
		req.Header().Set(IdempotencyKeyHeader, key)
		_, err = c.Execute(ctx, req)
		return err
	}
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
	if c.app.commands[c.name] == nil {
		return fmt.Errorf("urdr: %s is bound to more than one command, so it cannot be scheduled", c.name)
	}
	data, err := c.encode(msg)
	if err != nil {
		return err
	}
	rc := cause.reaction()
	return c.app.store.Schedule(ctx, rc.tx, Scheduled{Key: rc.nextKey(), Command: c.name, Data: data, Due: at})
}

// Handle runs the command and responds with where its events landed.
func (c *Command[S, M]) Handle(ctx context.Context, req *connect.Request[M]) (*connect.Response[urdrv1.CommandResult], error) {
	res, err := c.Execute(ctx, req)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(urdrv1.CommandResult_builder{
		StreamId: res.StreamID,
		Version:  res.Version,
		Position: res.Position,
	}.Build()), nil
}

// Execute runs the command and returns what it did, for a command that
// builds its own response.
func (c *Command[S, M]) Execute(ctx context.Context, req *connect.Request[M]) (Result[S], error) {
	store := c.app.store
	ref := StreamRef{Type: c.typ, ID: c.id(req.Msg)}
	key := req.Header().Get(IdempotencyKeyHeader)
	if key != "" {
		o, ok, err := store.Outcome(ctx, key, c.app.retention)
		if err != nil {
			return Result[S]{}, internal(err)
		}
		if ok {
			return c.replay(ctx, ref, o)
		}
	}
	for range c.app.maxAttempts {
		state, version, err := c.fold(ctx, ref.ID, 0)
		if err != nil {
			return Result[S]{}, internal(err)
		}
		events, next, err := c.decide(ctx, state, req.Msg)
		if err != nil {
			if ie := (internalError{}); errors.As(err, &ie) {
				return Result[S]{}, internal(ie.err)
			}
			return Result[S]{}, c.reject(ctx, ref, key, rejection(err))
		}
		a := Append{Stream: ref, Expected: version, Events: events, Retention: c.app.retention}
		if key != "" {
			a.Outcome = &Outcome{Key: key, Stream: ref, Command: c.name}
		}
		records, err := store.Append(ctx, a, c.app.applyInline(ref.Type))
		switch {
		case errors.Is(err, ErrVersionConflict):
			continue
		case errors.Is(err, ErrDuplicateCommand):
			return c.replayRecorded(ctx, ref, key)
		case err != nil && store.IsUniqueViolation(err):
			return Result[S]{}, c.reject(ctx, ref, key, connect.NewError(connect.CodeAlreadyExists, errors.New("a unique value is already taken")))
		case err != nil:
			return Result[S]{}, internal(err)
		}
		res := Result[S]{StreamID: ref.String(), Version: version + uint64(len(records)), State: next}
		if len(records) > 0 {
			res.Position = records[len(records)-1].Position
		}
		return res, nil
	}
	return Result[S]{}, connect.NewError(connect.CodeAborted,
		fmt.Errorf("%s changed under the command %d times in a row", ref, c.app.maxAttempts))
}

// reject records a rejected command's outcome when it has a key, and returns
// the rejection (or the outcome another request recorded first).
func (c *Command[S, M]) reject(ctx context.Context, ref StreamRef, key string, rej *connect.Error) error {
	if key == "" {
		return rej
	}
	err := c.app.store.Reject(ctx, Outcome{Key: key, Stream: ref, Command: c.name, Code: rej.Code(), Message: rej.Message()}, c.app.retention)
	if errors.Is(err, ErrDuplicateCommand) {
		_, err := c.replayRecorded(ctx, ref, key)
		return err
	}
	if err != nil {
		return internal(err)
	}
	return rej
}

func (c *Command[S, M]) replayRecorded(ctx context.Context, ref StreamRef, key string) (Result[S], error) {
	o, ok, err := c.app.store.Outcome(ctx, key, c.app.retention)
	if err != nil {
		return Result[S]{}, internal(err)
	}
	if !ok {
		return Result[S]{}, internal(fmt.Errorf("urdr: the outcome of %s is missing", key))
	}
	return c.replay(ctx, ref, o)
}

// replay returns a recorded outcome as this request's.
func (c *Command[S, M]) replay(ctx context.Context, ref StreamRef, o Outcome) (Result[S], error) {
	if o.Stream != ref || o.Command != c.name {
		return Result[S]{}, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("the %s %q was used for another command", IdempotencyKeyHeader, o.Key))
	}
	if o.Code != 0 {
		return Result[S]{}, connect.NewError(o.Code, errors.New(o.Message))
	}
	res := Result[S]{StreamID: ref.String(), Version: o.Version, Position: o.Position}
	if o.Version > 0 {
		state, _, err := c.fold(ctx, ref.ID, o.Version)
		if err != nil {
			return Result[S]{}, internal(err)
		}
		res.State = state
	}
	return res, nil
}

// rejection is a handler's error as the client sees it.
func rejection(err error) *connect.Error {
	if ce := new(connect.Error); errors.As(err, &ce) {
		return ce
	}
	return connect.NewError(connect.CodeFailedPrecondition, err)
}

// internalError marks an error that is a bug or an outage, not a decision.
type internalError struct{ err error }

func (e internalError) Error() string { return e.err.Error() }

func internal(err error) error {
	return connect.NewError(connect.CodeInternal, err)
}
