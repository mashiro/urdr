package urdr

import (
	"context"
	"slices"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/recovery"
)

// restoreOmissions runs before publication and before workers can start.
// A new generation replays the updates of its predecessors. Only exclusions
// survive a restore. A surviving generation needs its own evidence of updates.
func (t *TrackedView[Tx]) restoreOmissions(ctx context.Context, g ViewGeneration) ([]string, error) {
	if t.skips == nil {
		return nil, nil
	}
	c := t.r.app.cell
	last := make([]string, c.Shards())
	var erasures uint64
	if err := t.authority(ctx, func(a ViewAuthority) (ViewAuthority, bool) {
		erasures = a.Erasures
		return a, false
	}); err != nil {
		return nil, err
	}
	// Only a decision made before the restore can finish a reservation
	// here. The original operator may still be running in the current epoch.
	var state *v.ReadViewResponse
	var releases []*v.ReleaseOmissionRequest
	err := t.skips.VisitSkips(ctx, t.r.contract.GetSkipLedger(), func(s recovery.ViewSkip, result recovery.SkipResult) error {
		if s.Source != g.Source || s.View != g.View {
			return nil
		}
		same := s.Generation == g.ID
		if same && s.Epoch != g.Epoch {
			return connect.Errorf(connect.CodeDataLoss, "generation %q reused across epochs", g.ID)
		}
		if s.Epoch == g.Epoch && (!same || result == recovery.Preparing) {
			// In the current epoch the original operator can still be
			// working. Its reservation pins the event until it finishes.
			return nil
		}
		if s.Epoch != g.Epoch && (result == recovery.Omitted || result == recovery.Applied) {
			if state == nil {
				var err error
				state, err = c.ReadView(ctx, v.ReadViewRequest_builder{View: g.View}.Build())
				if err != nil {
					return err
				}
			}
			view := state.GetState()
			if slices.Contains(view.GetOmissions(), s.Operation) {
				releases = append(releases, v.ReleaseOmissionRequest_builder{
					SourceEpoch: g.Epoch, OperationId: s.Operation, Subscriber: view.GetServing(), Generation: s.Generation,
					Position: s.Position, Completed: result == recovery.Omitted,
				}.Build())
			}
		}
		if !same && result == recovery.Applied {
			return nil
		}
		// Do not hold a database connection while reading the Cell. The
		// erasure counter below fences a deletion between these two reads.
		event, err := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: s.Position}.Build())
		if connect.CodeOf(err) == connect.CodeNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		if event.GetRecord().GetPosition() != s.Position {
			return connect.NewError(connect.CodeDataLoss, "the event of a View omission changed")
		}
		restored, err := t.restoreResult(ctx, g, erasures, s, result)
		if err != nil {
			return err
		}
		if restored == ViewOmitted {
			j, err := c.ShardOf(s.Position)
			if err != nil {
				return err
			}
			if last[j] != "" {
				cmp, ok := c.ComparePositions(last[j], s.Position)
				if !ok {
					return connect.NewError(connect.CodeDataLoss, "incomparable View omissions")
				}
				if cmp >= 0 {
					return nil
				}
			}
			last[j] = s.Position
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// A pending reservation pins the serving generation. ReleaseOmission
	// rechecks the operation, subscriber, generation and position together
	// and publishes the exclusion before admitting any new dependent.
	for _, req := range releases {
		if _, err := c.ReleaseOmission(ctx, req); err != nil {
			return nil, err
		}
	}
	return slices.DeleteFunc(last, func(p string) bool { return p == "" }), nil
}

// restoreResult returns what the generation has about the event from now on. An
// erasure comes before every result of the ledger.
func (t *TrackedView[Tx]) restoreResult(ctx context.Context, g ViewGeneration, erasures uint64, s recovery.ViewSkip, result recovery.SkipResult) (restored ViewResult, err error) {
	err = t.db.Transact(ctx, func(tx Tx) error {
		a, err := t.db.Lock(ctx, tx, t.name)
		if err != nil {
			return err
		}
		if a.Erasures != erasures {
			return connect.NewError(connect.CodeAborted, "erasure during View recovery: retry registration")
		}
		e, err := t.db.Evidence(ctx, tx, g, []string{s.Position})
		if err != nil {
			return err
		}
		if e.Epoch != g.Epoch || e.Generation != g {
			return connect.NewError(connect.CodeFailedPrecondition, "View generation changed during recovery")
		}
		restored = e.Results[s.Position]
		if restored == ViewErased {
			return nil
		}
		switch result {
		case recovery.Applied:
			if restored == ViewApplied {
				return nil
			}
			if restored == 0 {
				return connect.Errorf(connect.CodeFailedPrecondition, "missing applied update in %s: rebuild the View as a new generation", t.r.name)
			}
		case recovery.Omitted:
			if restored == 0 {
				restored, err = t.db.(ViewOmissionStore[Tx]).RestoreOmission(ctx, tx, g, s.Position)
				if err != nil {
					return err
				}
			}
			if restored == ViewOmitted || restored == ViewErased {
				return nil
			}
		case recovery.Preparing:
			return connect.Errorf(connect.CodeFailedPrecondition, "resolve View omission %q before recovery", s.Operation)
		}
		return connect.Errorf(connect.CodeDataLoss, "ledger contradicts the evidence of %s at %s", t.r.name, s.Position)
	})
	return restored, err
}
