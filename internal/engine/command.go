package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr/store"
)

// IdempotencyKeyHeader carries a command's id; a command sent again with the
// same key gets the first outcome.
const IdempotencyKeyHeader = "Idempotency-Key"

// Command is one command to execute on a stream with state S.
type Command[S any] struct {
	Stream store.StreamRef
	// Name is the command message's full name.
	Name string
	// Key is the command's Idempotency-Key, or empty.
	Key string
	// Fold builds the stream's state up to and including version upTo
	// (every event when it is 0), returning the state and its version.
	Fold func(ctx context.Context, upTo uint64) (S, uint64, error)
	// Decide runs the handler on the state, returning the encoded events
	// and the state after them. An InternalError is a bug, not a decision.
	Decide func(ctx context.Context, state S) ([]store.NewEvent, S, error)
	// Inline applies the stream type's inline projections.
	Inline func(ctx context.Context, tx *sql.Tx, records []store.Record) error
}

// Result is what a command did.
type Result[S any] struct {
	// Before is the stream's version before the command.
	Before   uint64
	Version  uint64
	Position uint64
	State    S
}

// Execute runs the command: it replays a recorded outcome for its key;
// otherwise decides on the stream's state and appends, deciding again when
// another command appended first, up to MaxAttempts times.
func Execute[S any](ctx context.Context, e *Engine, c Command[S]) (Result[S], error) {
	if c.Key != "" {
		o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention)
		if err != nil {
			return Result[S]{}, Internal(err)
		}
		if ok {
			return replay(ctx, c, o)
		}
	}
	for range e.MaxAttempts {
		state, version, err := c.Fold(ctx, 0)
		if err != nil {
			return Result[S]{}, Internal(err)
		}
		events, next, err := c.Decide(ctx, state)
		if err != nil {
			if ie := (InternalError{}); errors.As(err, &ie) {
				return Result[S]{}, Internal(ie.Err)
			}
			return Result[S]{}, reject(ctx, e, c, rejection(err))
		}
		a := store.Append{Stream: c.Stream, Expected: version, Events: events, Retention: e.Retention}
		if c.Key != "" {
			a.Outcome = &store.Outcome{Key: c.Key, Stream: c.Stream, Command: c.Name}
		}
		records, err := e.Store.Append(ctx, a, c.Inline)
		switch {
		case errors.Is(err, store.ErrVersionConflict):
			continue
		case errors.Is(err, store.ErrDuplicateCommand):
			return replayRecorded(ctx, e, c)
		case err != nil && e.Store.IsUniqueViolation(err):
			return Result[S]{}, reject(ctx, e, c, connect.NewError(connect.CodeAlreadyExists, errors.New("a unique value is already taken")))
		case err != nil:
			return Result[S]{}, Internal(err)
		}
		res := Result[S]{Before: version, Version: version + uint64(len(records)), State: next}
		if len(records) > 0 {
			res.Position = records[len(records)-1].Position
		}
		return res, nil
	}
	return Result[S]{}, connect.NewError(connect.CodeAborted,
		fmt.Errorf("%s changed under the command %d times in a row", c.Stream, e.MaxAttempts))
}

// reject records a rejected command's outcome when it has a key, and returns
// the rejection (or the outcome another request recorded first).
func reject[S any](ctx context.Context, e *Engine, c Command[S], rej *connect.Error) error {
	if c.Key == "" {
		return rej
	}
	err := e.Store.Reject(ctx, store.Outcome{Key: c.Key, Stream: c.Stream, Command: c.Name, Code: rej.Code(), Message: rej.Message()}, e.Retention)
	if errors.Is(err, store.ErrDuplicateCommand) {
		_, err := replayRecorded(ctx, e, c)
		return err
	}
	if err != nil {
		return Internal(err)
	}
	return rej
}

func replayRecorded[S any](ctx context.Context, e *Engine, c Command[S]) (Result[S], error) {
	o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention)
	if err != nil {
		return Result[S]{}, Internal(err)
	}
	if !ok {
		return Result[S]{}, Internal(fmt.Errorf("urdr: the outcome of %s is missing", c.Key))
	}
	return replay(ctx, c, o)
}

// replay returns a recorded outcome as this request's.
func replay[S any](ctx context.Context, c Command[S], o store.Outcome) (Result[S], error) {
	if o.Stream != c.Stream || o.Command != c.Name {
		return Result[S]{}, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("the %s %q was used for another command", IdempotencyKeyHeader, o.Key))
	}
	if o.Code != 0 {
		return Result[S]{}, connect.NewError(o.Code, errors.New(o.Message))
	}
	res := Result[S]{Before: o.Version, Version: o.Version, Position: o.Position}
	if o.Version > 0 {
		state, _, err := c.Fold(ctx, o.Version)
		if err != nil {
			return Result[S]{}, Internal(err)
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

// InternalError marks an error from deciding that is a bug, not a decision.
type InternalError struct{ Err error }

func (e InternalError) Error() string { return e.Err.Error() }

// Internal is an error the client sees as Internal.
func Internal(err error) error {
	return connect.NewError(connect.CodeInternal, err)
}
