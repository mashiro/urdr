package urdr

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// maxMoves is how often one attempt of a scheduled command moves it. An attempt
// has a lease, so only one that outlives its lease finds another release moving
// the command at the same time. The next attempt follows the moves that are
// recorded, however many there are.
const maxMoves = 8

// movedError is the outcome of a scheduled command that another release took to
// the streams that it chooses.
type movedError struct{ to engine.Moved }

func (*movedError) Error() string { return "the command moved to other streams" }

// targets returns the streams that this release chooses for a scheduled
// command, or an error if they can be of no use. The id of a stream that urdr
// makes is the same in every attempt, also after an operator rebooked the command
// under another key.
func (c *Command[S, C]) targets(s store.Scheduled, cmd C) ([]store.StreamRef, error) {
	refs, err := c.named(cmd, s.MadeUnder)
	if err != nil {
		return nil, err
	}
	return refs, usable(refs)
}

// usable refuses streams that no command can run on.
func usable(refs []store.StreamRef) error {
	for _, ref := range refs {
		if !cellatomic.ValidStream(ref.Type, ref.ID) {
			return connect.Errorf(connect.CodeInvalidArgument, "invalid stream %s", ref)
		}
	}
	return distinct(refs)
}

// fire runs a scheduled command on the streams that this release chooses for
// it. Another release may have chosen others and decided the command there, or
// may still do so. The outcome under the command ID on those streams therefore
// comes first: without a decision, it records that the command moved here.
func (c *Command[S, C]) fire(ctx context.Context, cmd C, s store.Scheduled) error {
	own, err := c.targets(s, cmd)
	if err != nil {
		return err
	}
	at := engine.Moved{Targets: s.Targets, CommandID: s.Key}
	for places, moves := 1, 0; ; places++ {
		// The digest is the one of the schedule. This release can compute another.
		run := attempt{refs: at.Targets, key: at.CommandID, hash: s.InputDigest, firing: s.Firing}
		if slices.Equal(own, at.Targets) {
			_, err = c.run(ctx, cmd, run, true)
		} else if moves > maxMoves {
			return connect.NewError(connect.CodeUnavailable, "releases that choose other streams for the command move it back and forth")
		} else {
			// The command can come back to a stream, so it has another ID there.
			var fresh bool
			fresh, err = c.move(ctx, run, engine.Moved{Targets: own, CommandID: s.Key + "/" + strconv.Itoa(places)})
			if fresh {
				moves++
			}
		}
		moved, ok := errors.AsType[*movedError](err)
		if !ok {
			return err
		}
		at = moved.to
	}
}

// move records that the command of run is decided elsewhere, unless there is an
// outcome. It returns what the outcome is now, as run does. fresh tells that the
// command may have moved now.
func (c *Command[S, C]) move(ctx context.Context, run attempt, to engine.Moved) (fresh bool, err error) {
	if err := c.app.refuseFormer(ctx); err != nil {
		return false, err
	}
	if run.id, err = c.app.identity(ctx); err != nil {
		return false, undecided(err)
	}
	rejection, err := to.Marshal()
	if err != nil {
		return false, engine.Failure(err)
	}
	for tries := 1; ; tries++ {
		out, err := c.findOnce(ctx, run)
		if err == nil && out == nil {
			fresh = true
			out, err = c.commitMove(ctx, run, rejection)
		}
		if err == nil {
			return fresh, c.outcome(run, out)
		}
		code := connect.CodeOf(err)
		if code != connect.CodeUnavailable && code != connect.CodeAborted || tries >= c.app.engine.MaxAttempts || !remoteRetry(ctx, tries) {
			return fresh, undecided(c.cellError(err))
		}
	}
}

// commitMove commits the move at the versions that the streams have now.
func (c *Command[S, C]) commitMove(ctx context.Context, run attempt, rejection []byte) (*v.CommitAtomicResponse, error) {
	origin, id := originFrom(ctx), newRunID()
	if origin.CorrelationID == "" {
		origin.CorrelationID = id
	}
	decisions := make([]*v.CommitDecisionRequest, len(run.refs))
	for i, ref := range run.refs {
		page, err := c.app.cell.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: ref.Type, StreamId: ref.ID}.Build())
		if err != nil {
			return nil, err
		}
		decisions[i] = v.CommitDecisionRequest_builder{
			StreamType: ref.Type, StreamId: ref.ID, ExpectedVersion: page.GetThroughVersion(),
			Command: c.name, CommandId: run.key, Payload: run.hash, Rejection: rejection, Firing: run.firing, Moved: true,
			RunId: id, CausedBy: origin.CausedBy, CorrelationId: origin.CorrelationID, Actor: origin.Actor, TraceParent: traceparent(ctx),
			Source: run.id.GetSource(), Epoch: run.id.GetEpoch(),
		}.Build()
	}
	return c.app.cell.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: decisions}.Build())
}

// outcome returns the error that a recorded outcome stands for, or nil for an
// accepted command.
func (c *Command[S, C]) outcome(run attempt, out *v.CommitAtomicResponse) error {
	if len(out.GetRejection()) == 0 {
		return nil
	}
	if to, err := engine.MovedTo(out.GetRejection()); err != nil {
		return err
	} else if to != nil {
		return &movedError{*to}
	}
	rejection, err := engine.UnmarshalRejection(out.GetRejection())
	if err != nil {
		return err
	}
	return decision.Recorded(rejection, c.decision(run, out))
}
