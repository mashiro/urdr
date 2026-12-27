package urdr

import (
	"context"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Reason tells apart the errors of urdr that share a Connect code. It crosses
// an RPC. None of these errors is a recorded decision.
type Reason string

const (
	// ReasonCommandIDReused is of a command ID that belongs to another
	// command on the stream. Something was decided under the ID. That may have
	// been this request with another input, so do not send it under a new ID
	// before you know what it was.
	ReasonCommandIDReused Reason = cellatomic.IDReusedReason
	// ReasonSourceMismatch is of a server whose Cell was replaced by that of
	// another application. It refuses every command until it is restarted.
	ReasonSourceMismatch Reason = cellatomic.SourceMismatchReason
	// ReasonOutcomeUnknown is of a command that ran while the database was
	// restored, and that has no outcome. The restore may have removed it.
	// Compare the business data before you send the request again.
	ReasonOutcomeUnknown Reason = cellatomic.OutcomeUnknownReason
	// ReasonStreamDeleted is of a command on a deleted stream.
	ReasonStreamDeleted Reason = cellatomic.StreamDeletedReason
	// ReasonOverloaded is of a command that found too many others waiting for
	// its stream in this process (WithMaxQueued). Try it again later.
	ReasonOverloaded Reason = cellatomic.OverloadedReason
	// ReasonEventUnknown is of a command that this release did not decide, because
	// it does not know a stored event that the decision depends on. A later release
	// has stored it (Ignorable). Send the same request again, so that it reaches a
	// process of that release. If the request has a command ID, an earlier
	// attempt may have been decided, and that process then answers with its outcome.
	ReasonEventUnknown Reason = cellatomic.EventUnknownReason
	// ReasonEventKnownNowhere is ReasonEventUnknown when no process runs that knows the
	// event, such as after a return to the former release. Do not look for another
	// process. Send the same request again once a release runs that has the event.
	ReasonEventKnownNowhere Reason = cellatomic.EventKnownNowhereReason
)

// ReasonOf returns the reason that urdr gave err, or "".
func ReasonOf(err error) Reason { return Reason(cellatomic.ReasonOf(err)) }

// attempt is what one run of a command holds fixed.
type attempt struct {
	refs []store.StreamRef
	key  string
	hash []byte
	// id is the Cell's identity when the run started. The run commits in that
	// epoch or not at all.
	id *v.IdentityResponse
	// firing is set for the command of a committed firing.
	firing bool
	// effect is set for a command that an Action sends. key is then the ID of the
	// effect, whose outcome can be of another command.
	effect *v.EffectSource
	// uncertain is set when a commit of this run may have gone through.
	uncertain bool
}

// maybeDecided is for a command without an ID after a commit that may have gone
// through. Some errors say that a process did not decide the command and that it can
// be sent again. It could then be decided twice.
func maybeDecided(err error) error {
	if !isEventUnknown(err) && !emission.IsRefused(err) && !cellatomic.HasReason(err, cellatomic.OverloadedReason) {
		return err
	}
	return connect.Errorf(connect.CodeUnknown, "the outcome of the command is unknown: an earlier attempt may have been committed, and the next one failed: %v", err)
}

func (a attempt) ephemeral() bool { return len(a.hash) == 0 }

// identity returns the Cell's source and epoch, as this App last read them.
func (a *App) identity(ctx context.Context) (*v.IdentityResponse, error) {
	if id := a.cellIdentity.Load(); id != nil {
		return id, nil
	}
	return a.readIdentity(ctx)
}

// readIdentity asks the Cell again. A restore starts another epoch of the same
// source. Another source is another application's log, which this App never
// moves to.
func (a *App) readIdentity(ctx context.Context) (*v.IdentityResponse, error) {
	for n := 1; ; n++ {
		id, err := a.cell.Identity(ctx, &v.IdentityRequest{})
		if err == nil {
			if err := a.sameSource(id.GetSource()); err != nil {
				return nil, err
			}
			a.cellIdentity.Store(id)
			return id, nil
		}
		if connect.CodeOf(err) != connect.CodeUnavailable || n >= a.engine.MaxAttempts || !remoteRetry(ctx, n) {
			if _, ok := engine.ContextCode(err); ok {
				err = queryFailure(err)
			}
			return nil, err
		}
	}
}

// sameSource checks the source the App opened.
func (a *App) sameSource(source string) error {
	if a.source == source {
		return nil
	}
	return replacedCell()
}

func replacedCell() error {
	return refusal(connect.CodeFailedPrecondition, ReasonSourceMismatch, "the server's Cell now holds the log of another application; check which Cell the process connects to and restart it")
}

func refusal(code connect.Code, reason Reason, format string, args ...any) *connect.Error {
	return cellatomic.WithReason(connect.Errorf(code, format, args...), string(reason))
}

func outcomeUnknown() error {
	return refusal(connect.CodeFailedPrecondition, ReasonOutcomeUnknown, "the outcome of the command is unknown because the database was restored since its first attempt")
}

// find looks up the recorded outcome of a run, or returns nil.
func (c *Command[S, C]) find(ctx context.Context, run attempt) (*v.CommitAtomicResponse, error) {
	for n := 1; ; n++ {
		out, err := c.findOnce(ctx, run)
		if connect.CodeOf(err) != connect.CodeUnavailable || n >= c.app.engine.MaxAttempts || !remoteRetry(ctx, n) {
			return out, c.cellError(err)
		}
	}
}

func (c *Command[S, C]) findOnce(ctx context.Context, run attempt) (*v.CommitAtomicResponse, error) {
	if len(run.refs) == 2 {
		found, err := c.app.cell.LookupAtomic(ctx, v.LookupAtomicRequest_builder{
			First: c.lookupRequest(run), SecondStreamType: run.refs[1].Type, SecondStreamId: run.refs[1].ID,
		}.Build())
		return found.GetOutcome(), err
	}
	found, err := c.app.cell.LookupDecision(ctx, c.lookupRequest(run))
	return cellatomic.Single(found.GetOutcome()), err
}

func (c *Command[S, C]) lookupRequest(run attempt) *v.LookupDecisionRequest {
	return v.LookupDecisionRequest_builder{
		StreamType: run.refs[0].Type, StreamId: run.refs[0].ID, Command: c.name, CommandId: run.key,
		Payload: run.hash, EphemeralOutcome: run.ephemeral(), Source: run.id.GetSource(), Effect: run.effect,
	}.Build()
}

// cellError explains an error of the Cell about a command.
func (c *Command[S, C]) cellError(err error) error {
	switch cellatomic.ReasonOf(err) {
	case cellatomic.EpochEndedReason:
		c.app.cellIdentity.Store(nil)
		return outcomeUnknown()
	case cellatomic.SourceMismatchReason:
		return replacedCell()
	case cellatomic.IDReusedReason, cellatomic.StreamDeletedReason:
		return decision.Refused(engine.Rejection(err))
	default:
		return err
	}
}

// recovered ends a run whose commit was refused because the database was
// restored. Only an outcome of an earlier commit can answer it.
func (c *Command[S, C]) recovered(ctx context.Context, run attempt, observation *commandTrace) (Result[S], error) {
	c.app.cellIdentity.Store(nil)
	if !run.uncertain {
		return Result[S]{}, connect.NewError(connect.CodeUnavailable, "the database was restored; send the command again")
	}
	out, err := c.find(ctx, run)
	if err != nil {
		return Result[S]{}, err
	}
	if out == nil {
		return Result[S]{}, outcomeUnknown()
	}
	var empty S
	return c.remoteResult(ctx, run, out, empty, 0, observation)
}
