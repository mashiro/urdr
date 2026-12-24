package emission

import (
	"context"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

type ledgerEntry struct {
	recovery.Erasure
	result recovery.ErasureResult
}

func (e ledgerEntry) ref() store.StreamRef {
	return store.StreamRef{Type: e.StreamType, ID: e.StreamID}
}

// Reconcile takes the ledger's erasures into a storage that was restored. A Cell
// calls it while the storage is isolated, so no command, worker or App runs. It
// can go on where an earlier call stopped.
func Reconcile(ctx context.Context, st Store, ledger recovery.ErasureLedger) error {
	if ledger == nil {
		return connect.NewError(connect.CodeInvalidArgument, "recovery: Reconcile needs the ledger of the erasures")
	}
	s := NewService(st)
	source, epoch := st.Identity()
	var all []ledgerEntry
	if err := ledger.VisitErasures(ctx, func(e recovery.Erasure, result recovery.ErasureResult) error {
		if e.Source == source {
			all = append(all, ledgerEntry{e, result})
		}
		return nil
	}); err != nil {
		return err
	}
	// Change nothing before the whole ledger fits the storage.
	undecided, err := s.compare(ctx, all)
	if err != nil {
		return err
	}
	for _, e := range all {
		end, err := s.settle(ctx, ledger, e)
		if err != nil {
			return err
		}
		switch end {
		case recovery.ErasureDecided:
			err = s.eraseAgain(ctx, e)
		case recovery.ErasureAborted:
			err = s.abortAgain(ctx, e)
		case recovery.ErasurePreparing:
		}
		if err != nil {
			return err
		}
	}
	return st.Update(ctx, func(tx Tx) error {
		running, err := readRunning(tx.Get)
		if err != nil {
			return err
		}
		running.SetRecordedOutside(running.GetRecordedOutside() || len(all) > 0)
		running.SetReconciledEpoch(epoch)
		running.SetUndecided(undecided)
		return save(tx, erasuresKey, running)
	})
}

// endOf returns how the operation ended in the history of the storage, or
// ErasurePreparing when that is open.
func endOf(op *v.StreamErasure) recovery.ErasureResult {
	switch op.GetStage() {
	case v.StreamErasure_STAGE_DECIDED, v.StreamErasure_STAGE_ERASED:
		return recovery.ErasureDecided
	case v.StreamErasure_STAGE_ABORTING, v.StreamErasure_STAGE_ABORTED:
		return recovery.ErasureAborted
	case v.StreamErasure_STAGE_UNSPECIFIED, v.StreamErasure_STAGE_PREPARING:
	}
	return recovery.ErasurePreparing
}

// compare refuses a ledger that contradicts the storage, and returns the
// operations of which neither knows the end.
func (s *Service) compare(ctx context.Context, all []ledgerEntry) (undecided []string, err error) {
	known := make(map[string]bool, len(all))
	for _, e := range all {
		known[e.Operation] = true
		op, err := s.recorded(ctx, e)
		if err != nil {
			return nil, err
		}
		end := endOf(op)
		if e.result == recovery.ErasurePreparing && end == recovery.ErasurePreparing {
			undecided = append(undecided, e.Operation)
		} else if e.result != recovery.ErasurePreparing && end != recovery.ErasurePreparing && e.result != end {
			return nil, conflict("the ledger says that the erasure %q was %s, and the storage that it was %s: use the ledger of this Cell", e.Operation, e.result, end)
		}
	}
	list, err := s.ListErasures(ctx, &v.ListErasuresRequest{})
	if err != nil {
		return nil, err
	}
	var needs []string
	for _, op := range list.GetErasures() {
		// One that was never prepared was never decided either.
		if op.GetRecordedOutside() && decided(op) {
			needs = append(needs, op.GetOperationId())
		}
	}
	if err := s.store.Read(ctx, func(get Get) error {
		all, err := readRunning(get)
		if err == nil && all.GetLastErased() != "" {
			needs = append(needs, all.GetLastErased())
		}
		return err
	}); err != nil {
		return nil, err
	}
	for _, id := range needs {
		if !known[id] {
			return nil, conflict("the ledger does not have the erasure %q, which the storage has decided: use the ledger of this Cell, not an old copy", id)
		}
	}
	slices.Sort(undecided)
	return undecided, nil
}

// recorded returns the operation of an entry, or nil when the storage does not
// know it.
func (s *Service) recorded(ctx context.Context, e ledgerEntry) (*v.StreamErasure, error) {
	if ref := e.ref(); !cellatomic.ValidName(e.Operation) || !cellatomic.ValidName(ref.Type) || !cellatomic.ValidName(ref.ID) {
		return nil, invalid("the ledger has an erasure %q of an invalid stream", e.Operation)
	}
	found, err := s.ReadErasure(ctx, v.ReadErasureRequest_builder{OperationId: e.Operation}.Build())
	if err != nil {
		return nil, err
	}
	if !found.HasErasure() {
		return nil, nil
	}
	return found.GetErasure(), e.matches(found.GetErasure())
}

func (e ledgerEntry) matches(op *v.StreamErasure) error {
	if refOf(op) != e.ref() || op.GetEpoch() != e.Epoch || !op.GetRecordedOutside() {
		return conflict("the erasure %q in the ledger is not the one of the storage: use the ledger of this Cell", e.Operation)
	}
	return nil
}

// settle completes an entry with the end that only the storage knows.
func (s *Service) settle(ctx context.Context, ledger recovery.ErasureLedger, e ledgerEntry) (recovery.ErasureResult, error) {
	if e.result != recovery.ErasurePreparing {
		return e.result, nil
	}
	op, err := s.recorded(ctx, e)
	if err != nil {
		return "", err
	}
	end := endOf(op)
	if end == recovery.ErasurePreparing {
		return end, nil
	}
	if err := ledger.FinishErasure(ctx, e.Erasure, end); err != nil {
		return "", fmt.Errorf("recovery: recording that the erasure %q was %s: %w", e.Operation, end, err)
	}
	return end, nil
}

// load reads the operation of an entry, or makes the one that the storage lost.
// The Views of a lost one erase by the ledger.
func (e ledgerEntry) load(tx Tx) (op *v.StreamErasure, err error) {
	op = new(v.StreamErasure)
	found, err := load(tx.Get, erasureKey+e.Operation, op)
	if err != nil || found {
		return op, err
	}
	return v.StreamErasure_builder{OperationId: e.Operation, Epoch: e.Epoch, StreamType: e.StreamType, StreamId: e.StreamID, RecordedOutside: true}.Build(), nil
}

// eraseAgain decides the operation without asking the subscribers, which had
// handled the stream in the history that the restore ended.
func (s *Service) eraseAgain(ctx context.Context, e ledgerEntry) error {
	ref, done := e.ref(), false
	if err := s.store.Exclude(ctx, func(tx Tx) error {
		op, err := e.load(tx)
		if done = op.GetStage() == v.StreamErasure_STAGE_ERASED; err != nil || done {
			return err
		}
		if m, err := tx.Mark(ref); err != nil {
			return err
		} else if m != Erased {
			// This forgets what they still hold of the stream.
			followers, err := tx.Followers(ref)
			if err != nil {
				return err
			}
			if err := tx.Drained(v.DeleteStreamRequest_builder{StreamType: ref.Type, StreamId: ref.ID, IgnoredSubscribers: followers}.Build()); err != nil {
				return err
			}
			if err := tx.SetMark(ref, Erased); err != nil {
				return err
			}
		}
		for _, p := range op.GetParticipants() {
			p.SetState(v.ErasureParticipant_STATE_ERASED)
		}
		op.SetStage(v.StreamErasure_STAGE_DECIDED)
		return saveErasure(tx, op)
	}); err != nil || done {
		return err
	}
	if err := s.store.Sweep(ctx, ref); err != nil {
		return err
	}
	return s.store.Update(ctx, func(tx Tx) error {
		op, err := e.load(tx)
		if err != nil {
			return err
		}
		op.SetCellErased(true)
		return endErasure(tx, op, v.StreamErasure_STAGE_ERASED)
	})
}

func (s *Service) abortAgain(ctx context.Context, e ledgerEntry) error {
	return s.store.Update(ctx, func(tx Tx) error {
		op, err := e.load(tx)
		switch {
		case err != nil || op.GetStage() == v.StreamErasure_STAGE_ABORTED:
			return err
		case op.GetStage() == v.StreamErasure_STAGE_UNSPECIFIED:
			// The storage never closed the stream for it.
			op.SetStage(v.StreamErasure_STAGE_ABORTED)
			return saveErasure(tx, op)
		}
		return release(tx, op)
	})
}

// InspectErasures reports what a restored storage still has to learn from the
// ledger.
func InspectErasures(get Get, epoch string) ([]recovery.Problem, error) {
	all, err := readRunning(get)
	if err != nil || !all.GetRecordedOutside() && len(all.GetUndecided()) == 0 {
		return nil, err
	}
	problem := func(format string, args ...any) recovery.Problem {
		return recovery.Problem{Check: "erasures", Detail: fmt.Sprintf(format, args...)}
	}
	if all.GetReconciledEpoch() != epoch {
		return []recovery.Problem{problem("the erasures of this Cell are in a ledger outside, which can know later ones: call Reconcile with it")}, nil
	}
	var out []recovery.Problem
	for _, id := range all.GetUndecided() {
		out = append(out, problem("nobody recorded how the erasure %q ended: record it with FinishErasure of the ledger and call Reconcile again", id))
	}
	return out, nil
}
