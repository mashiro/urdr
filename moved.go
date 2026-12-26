package urdr

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// maxMoves is how often one attempt of a scheduled command follows it to other
// streams. Only releases that run at the same time move it back and forth, and
// the next attempt goes on where this one ended.
const maxMoves = 64

// movedError is the outcome of a scheduled command that another release took to
// the streams that it chooses.
type movedError struct{ to engine.Moved }

func (*movedError) Error() string { return "the command moved to other streams" }

// targets returns the streams that this release chooses for a scheduled
// command. A stream whose id urdr made keeps that id, also after an operator
// rebooked the command under another key.
func (c *Command[S, C]) targets(s store.Scheduled, cmd C) ([]store.StreamRef, error) {
	refs := c.streams(cmd)
	for i, ref := range refs {
		if ref.ID == "" && c.newID[i] != nil && len(s.Targets) == len(refs) && s.Targets[i].Type == ref.Type {
			refs[i].ID = s.Targets[i].ID
		}
	}
	if !slices.ContainsFunc(refs, func(ref store.StreamRef) bool { return ref.ID == "" }) {
		return refs, nil
	}
	return c.named(cmd, s.Key)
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
	for n := range maxMoves {
		run := attempt{refs: at.Targets, key: at.CommandID, firing: s.Firing}
		if slices.Equal(own, at.Targets) {
			_, err = c.run(ctx, cmd, run, true)
		} else {
			// The command can come back to a stream, so it has another ID there.
			err = c.move(ctx, cmd, run, engine.Moved{Targets: own, CommandID: s.Key + "/" + strconv.Itoa(n+1)})
		}
		moved, ok := errors.AsType[*movedError](err)
		if !ok {
			return err
		}
		at = moved.to
	}
	return connect.NewError(connect.CodeUnavailable, "releases that choose other streams for the command move it back and forth")
}

// move records that the command of run is decided elsewhere, unless there is an
// outcome. It returns what the outcome is now, as run does.
func (c *Command[S, C]) move(ctx context.Context, cmd C, run attempt, to engine.Moved) error {
	if err := c.app.refuseFormer(ctx); err != nil {
		return err
	}
	var err error
	if run.hash, err = c.requestHash(cmd, run.key); err != nil {
		return err
	}
	if run, err = c.begin(ctx, cmd, run); err != nil {
		return err
	}
	rejection, err := to.Marshal()
	if err != nil {
		return engine.Failure(err)
	}
	for tries := 1; ; tries++ {
		out, err := c.findOnce(ctx, run)
		if err == nil && out == nil {
			out, err = c.commitMove(ctx, run, rejection)
		}
		if err == nil {
			return c.outcome(run, out)
		}
		code := connect.CodeOf(err)
		if code != connect.CodeUnavailable && code != connect.CodeAborted || tries >= c.app.engine.MaxAttempts || !remoteRetry(ctx, tries) {
			return undecided(c.cellError(err))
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
			Command: c.name, CommandId: run.key, Payload: run.hash, Rejection: rejection, Firing: run.firing,
			RunId: id, CausedBy: origin.CausedBy, CorrelationId: origin.CorrelationID, Actor: origin.Actor, TraceParent: traceparent(ctx),
			Source: run.id.GetSource(), Epoch: run.id.GetEpoch(),
		}.Build()
	}
	return underContract(ctx, c.app, decisions, func() (*v.CommitAtomicResponse, error) {
		return c.app.cell.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: decisions}.Build())
	})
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
