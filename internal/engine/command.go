package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// Command is one command to execute on a stream with state S.
type Command[S any] struct {
	Stream store.StreamRef
	// Name is the command message's full name.
	Name string
	// Key is the command's id, or empty: a command run again with the same
	// key gets the first outcome.
	Key string
	// Fold builds the stream's state up to and including version upTo
	// (every event when it is 0), returning the state and its version.
	Fold func(ctx context.Context, upTo uint64) (S, uint64, error)
	// Decide runs the handler on the state, returning the encoded events
	// and the state after them. An InternalError is a bug, not a decision.
	Decide func(ctx context.Context, state S) ([]store.NewEvent, S, error)
	// Inline applies the stream type's inline projections.
	Inline func(ctx context.Context, tx *sql.Tx, records []store.Record) error
	// TraceContext is stored with the events, for the work they cause.
	TraceContext string
	// Metadata is stored with the events.
	Metadata store.Metadata
}

// Result is what a command did.
type Result[S any] struct {
	// Before is the stream's version before the command.
	Before uint64
	// Attempts is how many times the command was decided; 0 for a replay
	// of a recorded outcome.
	Attempts int
	// Replayed reports that the command returned the outcome recorded for
	// its id, accepted or rejected, instead of running. It is set along with
	// a replayed rejection's error too.
	Replayed bool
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
			return Result[S]{}, Failure(err)
		}
		if ok {
			return replay(ctx, c, o)
		}
	}
	for attempt := 1; attempt <= e.MaxAttempts; attempt++ {
		state, version, err := c.Fold(ctx, 0)
		if err != nil {
			return Result[S]{}, Failure(err)
		}
		events, next, err := c.Decide(ctx, state)
		if err != nil {
			if ie := (InternalError{}); errors.As(err, &ie) {
				return Result[S]{}, Failure(ie.Err)
			}
			rej := rejection(err)
			if !IsDecision(rej.Code()) {
				// An outage or a cancellation: the command may run again.
				return Result[S]{}, rej
			}
			return Result[S]{}, reject(ctx, e, c, rej)
		}
		a := store.Append{Stream: c.Stream, Expected: version, Events: events, Retention: e.Retention, TraceContext: c.TraceContext,
			Metadata: c.Metadata}
		if c.Key != "" {
			a.Outcome = &store.Outcome{Key: c.Key, Stream: c.Stream, Command: c.Name}
		}
		records, err := e.Store.Append(ctx, a, c.Inline)
		switch {
		case errors.Is(err, store.ErrVersionConflict):
			continue
		case errors.Is(err, store.ErrDuplicateCommand):
			return replayRecorded(ctx, e, c)
		case errors.Is(err, store.ErrDeleted):
			return Result[S]{}, reject(ctx, e, c, connect.Errorf(connect.CodeFailedPrecondition, "%s was deleted", c.Stream))
		case err != nil && e.Store.IsUniqueViolation(err):
			return Result[S]{}, reject(ctx, e, c, connect.NewError(connect.CodeAlreadyExists, "a unique value is already taken"))
		case err != nil:
			return Result[S]{}, Failure(err)
		}
		res := Result[S]{Before: version, Attempts: attempt, Version: version + uint64(len(records)), State: next}
		if len(records) > 0 {
			res.Position = records[len(records)-1].Position
		}
		return res, nil
	}
	return Result[S]{}, connect.Errorf(connect.CodeAborted,
		"%s changed under the command %d times in a row", c.Stream, e.MaxAttempts)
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
		return Failure(err)
	}
	return rej
}

func replayRecorded[S any](ctx context.Context, e *Engine, c Command[S]) (Result[S], error) {
	o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	if !ok {
		return Result[S]{}, Failure(fmt.Errorf("urdr: the outcome of %s is missing", c.Key))
	}
	return replay(ctx, c, o)
}

// replay returns a recorded outcome as this request's.
func replay[S any](ctx context.Context, c Command[S], o store.Outcome) (Result[S], error) {
	if o.Stream != c.Stream || o.Command != c.Name {
		return Result[S]{}, connect.NewError(connect.CodeInvalidArgument,
			"the command id was used for another command")
	}
	if o.Code != 0 {
		return Result[S]{Replayed: true}, connect.NewError(o.Code, o.Message)
	}
	res := Result[S]{Before: o.Version, Version: o.Version, Position: o.Position, Replayed: true}
	if o.Version > 0 {
		state, _, err := c.Fold(ctx, o.Version)
		if err != nil {
			return Result[S]{}, Failure(err)
		}
		res.State = state
	}
	return res, nil
}

// rejection is a handler's error as the client sees it: a *connect.Error
// keeps its code, a context's end is Canceled or DeadlineExceeded, and any
// other error is FailedPrecondition.
func rejection(err error) *connect.Error {
	if ce := new(connect.Error); errors.As(err, &ce) {
		return ce
	}
	if code, ok := contextCode(err); ok {
		return connect.NewError(code, err.Error()).WithCause(err)
	}
	return connect.NewError(connect.CodeFailedPrecondition, err.Error()).WithCause(err)
}

// IsDecision reports whether an error code is a command's decision, recorded
// under its id, rather than an outage, a lost race or a cancellation.
func IsDecision(code connect.Code) bool {
	return !slices.Contains([]connect.Code{
		connect.CodeInternal, connect.CodeUnknown, connect.CodeAborted, connect.CodeUnavailable,
		connect.CodeCanceled, connect.CodeDeadlineExceeded,
	}, code)
}

func contextCode(err error) (connect.Code, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return connect.CodeDeadlineExceeded, true
	}
	return 0, false
}

// InternalError marks an error from deciding that is a bug, not a decision.
type InternalError struct{ Err error }

func (e InternalError) Error() string { return e.Err.Error() }

// Failure is an error from storing or loading as the client sees it:
// Canceled or DeadlineExceeded when the context ended, else Internal. The
// error itself stays a cause, for logs and traces, and is not sent.
func Failure(err error) error {
	if code, ok := contextCode(err); ok {
		return connect.NewError(code, code.String()).WithCause(err)
	}
	return connect.NewError(connect.CodeInternal, "internal error").WithCause(err)
}
