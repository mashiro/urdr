package urdr

import (
	"context"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
)

// AllowOmissions opts this generation into operator skips. Call it before
// starting the View, with a ledger outside both backup sets.
func (t *TrackedView[Tx]) AllowOmissions(ledger recovery.SkipLedger) {
	t.r.app.register("allowing omissions for " + t.r.name)
	if _, ok := t.db.(ViewOmissionStore[Tx]); !ok || ledger == nil || t.skips != nil {
		panic("urdr: allowing omissions requires a ViewOmissionStore and one skip ledger")
	}
	t.r.contract.SetAllowOmission(true)
	t.skips = ledger
}

// SkipFailed resolves the failed event at position. Authenticate the operator
// before calling. Pass a fresh operation ID and the actor's identity, and
// preserve both for every retry, even if an answer is lost.
// ViewApplied means the ordinary update committed first.
func (t *TrackedView[Tx]) SkipFailed(ctx context.Context, position, operation, actor string) (ViewResult, error) {
	g := t.bound.Load()
	if t.skips == nil || g == nil {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the View must be started with omissions enabled")
	}
	if !cellatomic.ValidName(operation) || !cellatomic.ValidName(actor) || position == "" {
		return 0, connect.NewError(connect.CodeInvalidArgument, "a View omission needs an operation ID, actor and position")
	}
	public, err := t.public(ctx)
	if err != nil {
		return 0, err
	}
	if public != g.Name {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "only the public generation can omit an update")
	}
	id, _ := t.r.contractID.Load().(string)
	skip := recovery.ViewSkip{View: g.View, Generation: g.ID, Position: position, Operation: operation, Source: g.Source, Epoch: g.Epoch}
	o := cellstate.Omission{Skip: skip, Subscriber: t.r.name, Contract: id, Actor: actor}
	c := t.r.app.cell
	result, err := o.Change(ctx, c, recovery.Preparing)
	if err != nil {
		return 0, err
	}
	if result == recovery.Preparing {
		if err := t.skips.PrepareSkip(ctx, skip); err != nil {
			if connect.CodeOf(err) == connect.CodeAlreadyExists {
				if releaseErr := o.ReleaseConflict(ctx, c); releaseErr != nil {
					return 0, releaseErr
				}
			}
			return 0, err
		}
		db := t.db.(ViewOmissionStore[Tx])
		if err := db.Transact(ctx, func(tx Tx) error {
			value, err := db.Omit(ctx, tx, *g, position)
			if err != nil {
				return err
			}
			switch value {
			case ViewApplied:
				result = recovery.Applied
			case ViewOmitted:
				result = recovery.Omitted
			default:
				return connect.NewError(connect.CodeDataLoss, "missing result of a View omission")
			}
			return nil
		}); err != nil {
			return 0, err
		}
		if err := t.skips.FinishSkip(ctx, skip, result); err != nil {
			return 0, err
		}
		if _, err := o.Change(ctx, c, result); err != nil {
			return 0, err
		}
	}
	switch result {
	case recovery.Applied:
		return ViewApplied, nil
	case recovery.Omitted:
		return ViewOmitted, nil
	case recovery.Preparing:
		return 0, connect.NewError(connect.CodeUnavailable, "the operator request is still in progress")
	}
	return 0, connect.NewError(connect.CodeDataLoss, "invalid result of a View omission")
}
