package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Command is one command to execute on its streams, whose combined state is S.
type Command[S any] struct {
	RequestHash  []byte
	Streams      []store.StreamRef
	Name         string
	Key          string
	Generated    []bool
	Prepare      func(ctx context.Context) error
	Expected     uint64
	StaleDecides bool
	Fold         func(ctx context.Context, streams []store.StreamRef, upTo []uint64, fresh bool) (state S, versions []uint64, cached bool, err error)
	Appended     func(records []store.Record)
	Decide       func(ctx context.Context, state S) ([][]store.NewEvent, S, error)
	// BuildInline computes pre-flight UniqueOps and ViewMutations (e.g.
	// StreamViews and Unique rules) from the decided events and post-command
	// state S so Store.Append can pipeline them in a single transaction.
	BuildInline func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent, next S) ([]store.UniqueOp, []store.ViewMutation, error)
	// Snapshots returns the snapshots to store with the events that take
	// the streams from the versions before to those after, in state next.
	Snapshots func(streams []store.StreamRef, before, after []uint64, next S) []store.SnapshotWrite
	// Inline runs stateful inline projections (raw SQL or View Update) inside
	// Append's transaction. Nil when there are none.
	Inline func(ctx context.Context, tx store.Tx, records []store.Record) error
	// Also runs inside Append's transaction after Inline with the Result.
	Also         func(ctx context.Context, tx store.Tx, res Result[S]) error
	TraceContext string
	Metadata     store.Metadata
}

// Result is what a command did.
type Result[S any] struct {
	Streams  []store.StreamRef
	Before   []uint64
	Attempts int
	Stale    bool
	Replayed bool
	Versions []uint64
	// Token is the compact consistency token naming the shard(s) and seq(s)
	// written by the command (e.g. "17:40291" or "17:40291,42:8810").
	Token  string
	State  S
	Cached bool
}

// Execute runs the command: replays a recorded outcome for its key, or decides
// on the streams' state and appends with optimistic concurrency retries.
func Execute[S any](ctx context.Context, e *Engine, c Command[S]) (result Result[S], err error) {
	source, err := e.Store.Source(ctx)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	defer func() { result.Token = store.ScopePosition(source, result.Token) }()

	if c.Prepare != nil {
		if err := c.Prepare(ctx); err != nil {
			return decided(ctx, e, c, err)
		}
	}
	// Until the command returns, so the next command of this process on
	// the stream decides on the state this one left.
	ctx, give, waited, err := e.turns.take(ctx, c.Streams)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	defer give()
	if waited > 0 {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Float64("urdr.turn.wait_ms", float64(waited.Microseconds())/1000))
	}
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
		events, next, err := c.Decide(ctx, state)
		if err != nil {
			if cached {
				if ctx.Err() != nil {
					return Result[S]{}, Failure(ctx.Err())
				}
				// A rejection with a command id is recorded at once, on
				// the condition that the streams are where the kept state
				// has them: the record is the check.
				if rej := Rejection(err); c.Key != "" && IsDecision(rej.Code()) {
					if res, stale, err := rejectAt(ctx, e, c, rej, streamVersions(c.Streams, versions)); !stale {
						return res, err
					}
				}
				fresh = true
				attempt--
				continue
			}
			return decided(ctx, e, c, err)
		}
		a, after, err := c.buildAppend(e.Retention, versions, events, next)
		if err != nil {
			return Result[S]{}, Failure(err)
		}
		res := Result[S]{
			Streams: c.Streams, Before: versions, Versions: after,
			State: next, Attempts: attempt, Cached: cached,
		}
		inline := c.Inline
		if c.Also != nil {
			inline = c.withResult(source, res)
		} else if !slices.ContainsFunc(events, func(es []store.NewEvent) bool { return len(es) > 0 }) {
			// Without events there is no inline work to hold a transaction open for.
			inline = nil
		}
		flight := e.heads.begin()
		records, err := e.Store.Append(ctx, a, inline)
		if err == nil {
			e.appended(records)
		}
		if e.heads.end(flight) {
			// Heads the store saw meanwhile, which are not this append's.
			e.lagged.tell(coord.NoticeEvents)
		}
		var also alsoError
		switch {
		case errors.As(err, &also):
			return Result[S]{}, also.err
		case errors.Is(err, store.ErrVersionConflict):
			if cached {
				attempt--
			}
			fresh = true
			continue
		case errors.Is(err, store.ErrDuplicateCommand):
			if taken := new(*store.DuplicateCommandError); errors.As(err, taken) {
				return replay(ctx, c, (*taken).Outcome)
			}
			return replayRecorded(ctx, e, c)
		case errors.Is(err, store.ErrDeleted) && cached:
			attempt--
			fresh = true
			continue
		case errors.Is(err, store.ErrDeleted):
			return reject(ctx, e, c, connect.NewError(connect.CodeFailedPrecondition, "a stream of the command was deleted"))
		case err != nil && e.Store.IsUniqueViolation(err):
			return reject(ctx, e, c, connect.NewError(connect.CodeAlreadyExists, "a unique value is already taken"))
		case err != nil:
			return Result[S]{}, Failure(err)
		}
		if c.Appended != nil {
			c.Appended(records)
		}
		res.Token = tokenOf(records)
		return res, nil
	}
	return unlessRecorded(ctx, e, c, connect.Errorf(connect.CodeAborted,
		"%s changed under the command %d times in a row", c.Streams[0], e.MaxAttempts))
}

// buildAppend keeps the expected versions on the writes and uses the
// resulting versions for views, snapshots and the recorded outcome.
func (c *Command[S]) buildAppend(retention time.Duration, versions []uint64, events [][]store.NewEvent, next S) (store.Append, []uint64, error) {
	a := store.Append{
		Writes:       make([]store.Write, len(c.Streams)),
		Retention:    retention,
		TraceContext: c.TraceContext,
		Metadata:     c.Metadata,
	}
	after := make([]uint64, len(c.Streams))
	for i, ref := range c.Streams {
		a.Writes[i] = store.Write{Stream: ref, Expected: versions[i], Events: events[i]}
		after[i] = versions[i] + uint64(len(events[i]))
	}
	if c.BuildInline != nil {
		uniques, views, err := c.BuildInline(c.Streams, after, events, next)
		if err != nil {
			return store.Append{}, nil, err
		}
		a.Uniques = uniques
		a.Views = views
	}
	if c.Snapshots != nil {
		a.Snapshots = c.Snapshots(c.Streams, versions, after, next)
	}
	if c.Key != "" {
		a.Outcome = &store.Outcome{
			Key:         c.Key,
			RequestHash: c.RequestHash,
			Streams:     streamVersions(c.Streams, after),
			Command:     c.Name,
		}
	}
	return a, after, nil
}

// withResult runs the caller's transaction callback after inline projections.
// The callback sees a scoped token even before Execute returns.
func (c *Command[S]) withResult(source string, base Result[S]) func(context.Context, store.Tx, []store.Record) error {
	return func(ctx context.Context, tx store.Tx, records []store.Record) error {
		// Also is given the append's result: it runs once the events
		// have their sequences.
		if len(records) > 0 && records[0].Seq == 0 {
			return store.ErrUnconfirmed
		}
		if c.Inline != nil {
			if err := c.Inline(ctx, tx, records); err != nil {
				return err
			}
		}
		res := base
		res.Token = store.ScopePosition(source, tokenOf(records))
		// The failure of a statement of Also is Also's, not the command's:
		// its statements are sent as it executes them.
		if im, ok := tx.(store.Immediate); ok {
			if err := im.Immediately(ctx); err != nil {
				return err
			}
		}
		if err := c.Also(ctx, tx, res); err != nil {
			return alsoError{err}
		}
		return nil
	}
}

// unlessRecorded returns the failure of a command, or the outcome recorded
// under its key: a command sent again may fail where the first did not, and
// gets the first result all the same.
func unlessRecorded[S any](ctx context.Context, e *Engine, c Command[S], failure error) (Result[S], error) {
	if c.Key != "" {
		if o, ok, err := e.Store.Outcome(ctx, c.Key, e.Retention); err == nil && ok {
			return replay(ctx, c, o)
		}
	}
	return Result[S]{}, failure
}

func tokenOf(records []store.Record) string {
	if len(records) == 0 {
		return ""
	}
	if len(records) == 1 {
		return records[0].Key().String()
	}
	keys := make([]store.EventKey, len(records))
	for i, r := range records {
		keys[i] = r.Key()
	}
	return store.FormatToken(keys...)
}

type alsoError struct{ err error }

func (e alsoError) Error() string { return e.err.Error() }
func (e alsoError) Unwrap() error { return e.err }

func stale[S any](ctx context.Context, e *Engine, c Command[S], version uint64) (Result[S], error) {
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
	res.Stale = errors.Is(err, rejection)
	return res, err
}

func decided[S any](ctx context.Context, e *Engine, c Command[S], err error) (Result[S], error) {
	rej := Rejection(err)
	if !IsDecision(rej.Code()) {
		return unlessRecorded(ctx, e, c, rej)
	}
	return reject(ctx, e, c, rej)
}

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

func reject[S any](ctx context.Context, e *Engine, c Command[S], rej *connect.Error) (Result[S], error) {
	res, _, err := rejectAt(ctx, e, c, rej, nil)
	return res, err
}

// rejectAt records the rejection of a command with a command id and returns
// it, or what was recorded under the id before. With at, the versions of the
// state the command was rejected on, it records nothing when a stream has
// moved on (stale), in the same round trip.
func rejectAt[S any](ctx context.Context, e *Engine, c Command[S], rej *connect.Error, at []store.StreamVersion) (res Result[S], stale bool, err error) {
	if c.Key == "" {
		return Result[S]{}, false, rej
	}
	status := &statuspb.Status{Code: int32(rej.Code()), Message: rej.Message()}
	for _, detail := range rej.Details() {
		status.Details = append(status.Details, connectproto.ErrorDetailToAny(detail))
	}
	data, err := proto.Marshal(status)
	if err != nil {
		return Result[S]{}, false, Failure(err)
	}
	err = e.Store.Reject(ctx, store.Outcome{
		Key:         c.Key,
		RequestHash: c.RequestHash,
		Streams:     streamVersions(c.Streams, nil),
		Command:     c.Name,
		Rejection:   data,
	}, at, e.Retention)
	switch taken := new(*store.DuplicateCommandError); {
	case errors.As(err, taken):
		res, err = replay(ctx, c, (*taken).Outcome)
		return res, false, err
	case errors.Is(err, store.ErrDuplicateCommand):
		res, err = replayRecorded(ctx, e, c)
		return res, false, err
	case at != nil && errors.Is(err, store.ErrVersionConflict):
		return Result[S]{}, true, nil
	case err != nil:
		return Result[S]{}, false, Failure(err)
	}
	return Result[S]{}, false, rej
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

func replay[S any](ctx context.Context, c Command[S], o store.Outcome) (Result[S], error) {
	same := bytes.Equal(o.RequestHash, c.RequestHash) && o.Command == c.Name && len(o.Streams) == len(c.Streams)
	streams := make([]store.StreamRef, len(o.Streams))
	for i := 0; same && i < len(c.Streams); i++ {
		streams[i] = o.Streams[i].Stream
		same = (i < len(c.Generated) && c.Generated[i]) || streams[i] == c.Streams[i]
	}
	if !same {
		return Result[S]{}, idReused()
	}
	if len(o.Rejection) > 0 {
		status := new(statuspb.Status)
		if err := proto.Unmarshal(o.Rejection, status); err != nil {
			return Result[S]{}, Failure(err)
		}
		rejection := connect.NewError(connect.Code(status.GetCode()), status.GetMessage())
		for _, a := range status.GetDetails() {
			detail, err := connectproto.NewErrorDetail(a)
			if err != nil {
				return Result[S]{}, Failure(err)
			}
			rejection = rejection.WithDetail(detail)
		}
		return Result[S]{Streams: streams, Replayed: true}, rejection
	}
	versions := make([]uint64, len(o.Streams))
	for i, s := range o.Streams {
		versions[i] = s.Version
	}
	state, _, _, err := c.Fold(ctx, streams, versions, true)
	if err != nil {
		return Result[S]{}, Failure(err)
	}
	return Result[S]{
		Streams:  streams,
		Replayed: true,
		Versions: versions,
		Token:    o.Token,
		State:    state,
	}, nil
}

// Rejection returns err as a *connect.Error (wrapping non-Connect errors as
// Internal, or Canceled/DeadlineExceeded for context errors).
func Rejection(err error) *connect.Error {
	if cerr := new(connect.Error); errors.As(err, &cerr) {
		return cerr
	}
	if code, ok := ContextCode(err); ok {
		return connect.NewError(code, err.Error()).WithCause(err)
	}
	return connect.NewError(connect.CodeInternal, "internal error").WithCause(err)
}

// Failure wraps an infrastructure error into a non-decision Connect error.
func Failure(err error) *connect.Error {
	if code, ok := ContextCode(err); ok {
		return connect.NewError(code, err.Error()).WithCause(err)
	}
	return connect.NewError(connect.CodeInternal, "internal error").WithCause(err)
}

// ContextCode maps context cancellation/deadline to its Connect code.
func ContextCode(err error) (connect.Code, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return connect.CodeCanceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return connect.CodeDeadlineExceeded, true
	}
	return 0, false
}

// idReusedDomain and idReusedReason are the google.rpc.ErrorInfo of the
// error for a command id that was used for another command.
const idReusedDomain, idReusedReason = "urdr", "COMMAND_ID_REUSED"

// idReused is the error for a command sent under the command id of
// another: InvalidArgument, with a detail that tells it from a command's
// own rejection (IDReused).
func idReused() *connect.Error {
	err := connect.NewError(connect.CodeInvalidArgument, "the command id was used for another command")
	if detail, derr := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Domain: idReusedDomain, Reason: idReusedReason}); derr == nil {
		err = err.WithDetail(detail)
	}
	return err
}

// IDReused reports whether err is that of a command sent under the
// command id of another: the command was not decided on, and what was
// recorded under the id is another command's. The detail it is told by
// crosses an RPC.
func IDReused(err error) bool {
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Code() != connect.CodeInvalidArgument {
		return false
	}
	for _, detail := range ce.Details() {
		if detail.Type != string((*errdetails.ErrorInfo)(nil).ProtoReflect().Descriptor().FullName()) {
			continue
		}
		info := new(errdetails.ErrorInfo)
		if proto.Unmarshal(detail.Value, info) == nil && info.GetDomain() == idReusedDomain && info.GetReason() == idReusedReason {
			return true
		}
	}
	return false
}

// IsDecision reports whether code is a domain decision recorded under a
// command id rather than a transient failure.
func IsDecision(code connect.Code) bool {
	switch code {
	case connect.CodeCanceled, connect.CodeUnknown, connect.CodeDeadlineExceeded,
		connect.CodeAborted, connect.CodeInternal, connect.CodeUnavailable:
		return false
	case connect.CodeInvalidArgument, connect.CodeNotFound, connect.CodeAlreadyExists,
		connect.CodePermissionDenied, connect.CodeResourceExhausted, connect.CodeFailedPrecondition,
		connect.CodeOutOfRange, connect.CodeUnimplemented, connect.CodeDataLoss, connect.CodeUnauthenticated:
		return true
	default:
		return true
	}
}
