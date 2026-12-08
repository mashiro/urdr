package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

// Command is one command to execute on its streams, whose state (all of
// them together) is S and whose message is C.
type Command[S, C any] struct {
	// Streams are the command's streams: one, or two for a command on
	// two streams.
	Streams []store.StreamRef
	// Name is the command message's full name.
	Name string
	// Key is the command's id, or empty: a command run again with the same
	// key gets the first outcome.
	Key string
	// Cmd is the command message passed to Decide.
	Cmd C
	// In is the input loaded by Prepare (if any), passed to Decide.
	In any
	// Generated reports, for each stream, that its id was made up for this
	// run: a repeated command id then names the stream it made the first
	// time, while the other streams must be the ones the command names.
	Generated [2]bool
	// Prepare, when not nil, runs once before the command is decided, after
	// a recorded outcome is ruled out: it loads what the decision needs
	// from outside. Its error ends the command as a Decide error does. A
	// command with a key and a Prepare reads its recorded outcome before
	// it prepares, so that a repeat does not prepare again.
	Prepare func(ctx context.Context) (any, error)
	// Expected is the version the first stream must be at for the command
	// to be decided, or 0 for no expectation: at another version, the
	// command is Aborted, or, with StaleDecides, rejected with
	// FailedPrecondition and recorded as a decision.
	Expected uint64
	// StaleDecides makes a stream at another version than Expected a
	// decision, for a command whose message cannot change when it is sent
	// again (a reaction's, a scheduled one).
	StaleDecides bool
	// Fold builds the streams' state, each up to and including its version
	// in upTo (every event when upTo is nil), returning the state and each
	// stream's version. Unless fresh, it may build the latest state from
	// events kept in memory, which may be behind the database: it reports
	// whether it did.
	Fold func(ctx context.Context, streams []store.StreamRef, upTo []uint64, fresh bool) (state S, versions [2]uint64, cached bool, err error)
	// Appended, when not nil, is told of the records the command appended,
	// once they are committed.
	Appended func(records []store.Record)
	// Decide runs the handler on the state, returning the encoded events
	// for each stream and the state after them. Its error is a decision
	// only when it is a *connect.Error with a decision's code (IsDecision).
	Decide func(ctx context.Context, state S, cmd C, in any) ([2][]store.NewEvent, S, error)
	// Inline applies the inline projections.
	Inline store.Inline
	// Also, when not nil, runs in the transaction that appends the
	// command's events, after Inline, with what the command did. Its error
	// rolls the transaction back and is returned as it is, unrecorded.
	Also func(ctx context.Context, tx *sql.Tx, res Result[S]) error
	// TraceContext is stored with the events, for the work they cause.
	TraceContext string
	// Metadata is stored with the events.
	Metadata store.Metadata
}

// Result is what a command did.
type Result[S any] struct {
	// Streams are the command's streams: the ones recorded under its key
	// when the outcome was replayed and the ids were generated.
	Streams []store.StreamRef
	// Before is each stream's version before the command.
	Before [2]uint64
	// Attempts is how many times the command was decided; 0 for a replay
	// of a recorded outcome.
	Attempts int
	// Stale reports that the command was refused because its first stream
	// was not at the expected version.
	Stale bool
	// Replayed reports that the command returned the outcome recorded for
	// its id, accepted or rejected, instead of running. It is set along with
	// a replayed rejection's error too.
	Replayed bool
	// Versions is each stream's version after the command.
	Versions []uint64
	// Position is the global position of the command's last event, or 0.
	Position uint64
	State    S
	// Cached reports that the command was decided on a state built from
	// events kept in memory rather than read from the database.
	Cached bool
}

// Execute runs the command: it decides on the streams' state and appends,
// deciding again when another command appended first, up to MaxAttempts
// times, and replays the outcome recorded for its key instead when there
// is one. The append reserves the key, and finds it taken
// (store.ErrDuplicateCommand) before it appends anything, so a new key
// costs no statement of its own; so does recording a rejection (Reject).
// For a recently recorded key, Execute reads the outcome before deciding.
// It also reads it on a duplicate, before Prepare runs, or
// when the command ends in what is not a decision (an outage, a handler's
// failure, a stale version), so that a repeat gets the recorded outcome
// whatever deciding again on today's state would give.
func Execute[S, C any](ctx context.Context, e *Engine, c Command[S, C]) (Result[S], error) {
	if c.Key != "" && (c.Prepare != nil || e.recentKey(c.Key)) {
		o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention)
		if err != nil {
			return Result[S]{}, Failure(err)
		}
		if ok {
			return replay(ctx, c, o)
		}
	}
	if c.Prepare != nil {
		var err error
		if c.In, err = c.Prepare(ctx); err != nil {
			return decided(ctx, e, c, err)
		}
	}
	// A state built from memory may be behind the database. Appending
	// checks each stream's version, so a decision with events for every
	// stream is refused when one has moved on, and decided again on what
	// the database holds. What appending does not check is decided again
	// on the database's state before it counts: a handler's error, a
	// stream left without an event, a version other than the one
	// expected, and a stream deleted since. Each happens once at most, as
	// fresh stays set.
	nStreams := len(c.Streams)
	fresh := false
	for attempt := 1; attempt <= e.MaxAttempts; attempt++ {
		state, versions, cached, err := c.Fold(ctx, c.Streams, nil, fresh)
		if err != nil {
			return Result[S]{}, Failure(err)
		}
		if c.Expected != 0 && versions[0] != c.Expected {
			if cached {
				fresh = true
				attempt--
				continue
			}
			return stale(ctx, e, c, versions[0])
		}
		events, next, err := c.Decide(ctx, state, c.Cmd, c.In)
		if err != nil {
			// Any error, a retried one too, may come of the stale state,
			// so none counts unless decided on the database's.
			if cached {
				if ctx.Err() != nil {
					return Result[S]{}, Failure(ctx.Err())
				}
				fresh = true
				attempt--
				continue
			}
			return decided(ctx, e, c, err)
		}
		if cached {
			empty := false
			for i := range nStreams {
				if len(events[i]) == 0 {
					empty = true
					break
				}
			}
			if empty {
				fresh = true
				attempt--
				continue
			}
		}
		a := store.Append{
			Writes:       make([]store.Write, nStreams),
			Retention:    e.Retention,
			TraceContext: c.TraceContext,
			Metadata:     c.Metadata,
		}
		after := make([]uint64, nStreams)
		for i, ref := range c.Streams {
			a.Writes[i] = store.Write{Stream: ref, Expected: versions[i], Events: events[i]}
			after[i] = versions[i] + uint64(len(events[i]))
		}
		if c.Key != "" {
			var sv [2]store.StreamVersion
			var streams []store.StreamVersion
			if nStreams <= len(sv) {
				for i, ref := range c.Streams {
					sv[i].Stream = ref
				}
				streams = sv[:nStreams]
			} else {
				streams = streamVersions(c.Streams, nil)
			}
			a.Outcome = &store.Outcome{Key: c.Key, Streams: streams, Command: c.Name}
		}
		inline := c.Inline
		if c.Also != nil {
			inline.Tx = func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
				if c.Inline.Tx != nil {
					if err := c.Inline.Tx(ctx, tx, records); err != nil {
						return err
					}
				}
				res := Result[S]{Streams: c.Streams, Before: versions, Attempts: attempt, Versions: after, State: next, Cached: cached}
				for _, r := range records {
					res.Position = max(res.Position, r.Position)
				}
				if err := c.Also(ctx, tx, res); err != nil {
					return alsoError{err}
				}
				return nil
			}
		}
		records, err := e.Store.Append(ctx, a, inline)
		if err != nil {
			var also alsoError
			switch {
			case errors.As(err, &also):
				return Result[S]{}, also.err
			case errors.Is(err, store.ErrVersionConflict):
				// A stale state is not a lost race: only a conflict on the
				// database's state counts as an attempt.
				if cached {
					attempt--
				}
				fresh = true
				continue
			case errors.Is(err, store.ErrDuplicateCommand):
				return replayRecorded(ctx, e, c)
			case errors.Is(err, store.ErrDeleted) && cached:
				// Kept from before the stream was deleted: decided again on
				// what the database holds, which may expect another version.
				attempt--
				fresh = true
				continue
			case errors.Is(err, store.ErrDeleted):
				return reject(ctx, e, c, connect.NewError(connect.CodeFailedPrecondition, "a stream of the command was deleted"))
			case e.Store.IsUniqueViolation(err):
				return reject(ctx, e, c, connect.NewError(connect.CodeAlreadyExists, "a unique value is already taken"))
			default:
				return Result[S]{}, Failure(err)
			}
		}
		if c.Key != "" {
			e.rememberKey(c.Key)
		}
		// Events appended in a transaction that is not committed yet may
		// be rolled back with it.
		if c.Appended != nil && !e.Store.InTransaction(ctx) {
			c.Appended(records)
		}
		res := Result[S]{Streams: c.Streams, Before: versions, Attempts: attempt, Versions: after, State: next, Cached: cached}
		for _, r := range records {
			res.Position = max(res.Position, r.Position)
		}
		return res, nil
	}
	return Result[S]{}, connect.Errorf(connect.CodeAborted,
		"%s changed under the command %d times in a row", c.Streams[0], e.MaxAttempts)
}

// alsoError is the error of a Command's Also, which the command returns
// as it is.
type alsoError struct{ err error }

func (e alsoError) Error() string { return e.err.Error() }
func (e alsoError) Unwrap() error { return e.err }

// stale refuses a command whose first stream is at another version than
// it expects: Aborted, not a decision, so that a request sent again at the
// version it then reads runs; or, with StaleDecides, a recorded rejection.
// The same command id may have run meanwhile, moving the stream itself:
// its outcome is then this request's.
func stale[S, C any](ctx context.Context, e *Engine, c Command[S, C], version uint64) (Result[S], error) {
	if c.Key != "" {
		o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention)
		if err != nil {
			return Result[S]{}, Failure(err)
		}
		if ok {
			return replay(ctx, c, o)
		}
	}
	msg := fmt.Sprintf("%s is at version %d, not %d", c.Streams[0], version, c.Expected)
	if !c.StaleDecides {
		return Result[S]{Stale: true}, connect.NewError(connect.CodeAborted, msg)
	}
	rejection := connect.NewError(connect.CodeFailedPrecondition, msg)
	res, err := reject(ctx, e, c, rejection)
	// Stale only when the stale rejection was recorded, not when another
	// outcome replayed or recording it failed.
	res.Stale = errors.Is(err, rejection)
	return res, err
}

// decided returns a Prepare or Decide error as the client sees it,
// recording it under the command's key when it is a decision.
func decided[S, C any](ctx context.Context, e *Engine, c Command[S, C], err error) (Result[S], error) {
	rej := Rejection(err)
	if !IsDecision(rej.Code()) {
		// An outage or a cancellation: the command may run again, unless
		// it ran already, which the outcome recorded for its key tells.
		if _, canceled := ContextCode(err); c.Key != "" && !canceled && ctx.Err() == nil {
			if o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention); err == nil && ok {
				return replay(ctx, c, o)
			}
		}
		return Result[S]{}, rej
	}
	return reject(ctx, e, c, rej)
}

// streamVersions pairs the streams with their versions (0 when versions is
// nil).
func streamVersions(streams []store.StreamRef, versions []uint64) []store.StreamVersion {
	out := make([]store.StreamVersion, len(streams))
	for i, s := range streams {
		out[i].Stream = s
		if versions != nil {
			out[i].Version = versions[i]
		}
	}
	return out
}

// reject records a rejected command's outcome when it has a key, and returns
// the rejection (or the outcome another request recorded first).
func reject[S, C any](ctx context.Context, e *Engine, c Command[S, C], rej *connect.Error) (Result[S], error) {
	if c.Key == "" {
		return Result[S]{}, rej
	}
	status := &statuspb.Status{Code: int32(rej.Code()), Message: rej.Message()}
	for _, detail := range rej.Details() {
		status.Details = append(status.Details, connectproto.ErrorDetailToAny(detail))
	}
	data, err := proto.Marshal(status)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	err = e.Store.Reject(ctx, store.Outcome{Key: c.Key, Streams: streamVersions(c.Streams, nil), Command: c.Name,
		Rejection: data}, e.Retention)
	if errors.Is(err, store.ErrDuplicateCommand) {
		return replayRecorded(ctx, e, c)
	}
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	e.rememberKey(c.Key)
	return Result[S]{}, rej
}

func replayRecorded[S, C any](ctx context.Context, e *Engine, c Command[S, C]) (Result[S], error) {
	o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	if !ok {
		return Result[S]{}, Failure(fmt.Errorf("urdr: the outcome of %s is missing", c.Key))
	}
	e.rememberKey(c.Key)
	return replay(ctx, c, o)
}

// replay returns a recorded outcome as this request's.
func replay[S, C any](ctx context.Context, c Command[S, C], o store.Outcome) (Result[S], error) {
	same := o.Command == c.Name && len(o.Streams) == len(c.Streams)
	streams := make([]store.StreamRef, len(o.Streams))
	for i := 0; same && i < len(c.Streams); i++ {
		streams[i] = o.Streams[i].Stream
		// A generated id differs on every run: the recorded one is the
		// command's.
		same = (i < len(c.Generated) && c.Generated[i]) || streams[i] == c.Streams[i]
	}
	if !same {
		return Result[S]{}, connect.NewError(connect.CodeInvalidArgument,
			"the command id was used for another command")
	}
	if len(o.Rejection) > 0 {
		status := new(statuspb.Status)
		if err := proto.Unmarshal(o.Rejection, status); err != nil {
			return Result[S]{}, Failure(err)
		}
		rejection := connect.NewError(connect.Code(status.GetCode()), status.GetMessage())
		for _, any := range status.GetDetails() {
			detail, err := connectproto.NewErrorDetail(any)
			if err != nil {
				return Result[S]{}, Failure(err)
			}
			rejection = rejection.WithDetail(detail)
		}
		return Result[S]{Streams: streams, Replayed: true}, rejection
	}
	versions := make([]uint64, len(o.Streams))
	var before [2]uint64
	for i, s := range o.Streams {
		versions[i] = s.Version
		if i < len(before) {
			before[i] = s.Version
		}
	}
	res := Result[S]{Streams: streams, Before: before, Versions: versions, Position: o.Position, Replayed: true}
	state, _, _, err := c.Fold(ctx, streams, versions, true)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	res.State = state
	return res, nil
}

// Rejection is a handler's error as the client sees it: a *connect.Error
// keeps its code, and any other error is a failure (Failure), not a
// decision: a bug, or an outage the handler ran into, which a command run
// again may not meet.
func Rejection(err error) *connect.Error {
	if ce := new(connect.Error); errors.As(err, &ce) {
		return ce
	}
	return Failure(err)
}

// IsDecision reports whether an error code is a command's decision, recorded
// under its id, rather than an outage, a lost race or a cancellation.
func IsDecision(code connect.Code) bool {
	return !slices.Contains([]connect.Code{
		connect.CodeInternal, connect.CodeUnknown, connect.CodeAborted, connect.CodeUnavailable,
		connect.CodeCanceled, connect.CodeDeadlineExceeded,
	}, code)
}

// ContextCode is the code of a context's end, Canceled or DeadlineExceeded,
// when err is one.
func ContextCode(err error) (connect.Code, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return connect.CodeDeadlineExceeded, true
	}
	return 0, false
}

// Failure is an error from storing or loading, or one a handler returned
// that is not a *connect.Error, as the client sees it: Canceled or
// DeadlineExceeded when the context ended, else Internal. The error itself
// stays a cause, for logs and traces, and is not sent.
func Failure(err error) *connect.Error {
	if code, ok := ContextCode(err); ok {
		return connect.NewError(code, code.String()).WithCause(err)
	}
	return connect.NewError(connect.CodeInternal, "internal error").WithCause(err)
}
