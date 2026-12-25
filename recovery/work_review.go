package recovery

import (
	"context"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
)

// WorkGap names why a backup has no place for an entry of a WorkLedger.
type WorkGap string

const (
	// WorkEventLost means that the restore removed the event. Nothing delivers
	// it again.
	WorkEventLost WorkGap = "event-lost"
	// WorkUnregistered means that no Action in the backup records the
	// processing ID in this ledger. A release that registers it later gets the
	// event again.
	WorkUnregistered WorkGap = "unregistered"
)

// WorkVerdict is an operator's account of an entry with a gap.
type WorkVerdict struct {
	Gap WorkGap
	// Operator says who decided, and Evidence what the decision rests on.
	Operator, Evidence string
}

func (v WorkVerdict) valid() bool {
	return (v.Gap == WorkEventLost || v.Gap == WorkUnregistered) &&
		strings.TrimSpace(v.Operator) != "" && strings.TrimSpace(v.Evidence) != "" &&
		utf8.ValidString(v.Operator) && utf8.ValidString(v.Evidence)
}

// WorkFinding is an entry with a gap that nobody has accounted for.
type WorkFinding struct {
	// Work is the choice, the last attempt or the decision of one key.
	Work ActionWork
	Gap  WorkGap
}

// ReviewWork lists what the ledger has and the isolated storage has no place
// for, without the entries that ReconcileWork has accounted for. It changes
// nothing. Fence writers to the ledger first.
func ReviewWork(ctx context.Context, s Storage, ledger WorkLedger) ([]WorkFinding, error) {
	report, id, err := workLedger(ctx, s, ledger)
	if err != nil {
		return nil, err
	}
	var findings []WorkFinding
	err = visitWork(ctx, ledger, id, report.Source, "", func(w workEntry) error {
		gap, err := s.CheckWork(ctx, w.ActionWork)
		if err == nil && gap != "" && !w.reconciled(gap) {
			findings = append(findings, WorkFinding{w.ActionWork, gap})
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return findings, nil
}

// ReconcileWork records in the ledger that an operator has accounted for a
// finding of ReviewWork, for example with the address of the case. RestoreWork
// then proceeds. It still installs every decision and Step whose event the
// backup has, so that an Action registered later finds them.
//
// An open send of an unregistered Action needs RemoteCommand.ConfirmWork
// first. Only for a lost event can a verdict stand for the outcome. Check the
// destination, because a delayed request can still arrive.
//
// The verdict holds for this gap and this fact in every later recovery. The
// storage has to find the same gap again before it counts. A verdict never
// changes, and repeating the call succeeds.
func ReconcileWork(ctx context.Context, ledger WorkLedger, f WorkFinding, operator, evidence string) error {
	verdict := WorkVerdict{Gap: f.Gap, Operator: operator, Evidence: evidence}
	if !verdict.valid() {
		return connect.NewError(connect.CodeInvalidArgument, "a verdict needs the gap, its operator and the evidence")
	}
	w, err := findWork(ctx, ledger, f.Work.Source, f.Work.Key)
	if err != nil {
		return err
	}
	if !w.sameFact(f.Work) {
		return connect.NewError(connect.CodeAborted, "the evidence changed: review the Action work again")
	}
	if f.Gap != WorkEventLost && w.open() {
		return unconfirmedWork(w.Key)
	}
	w.Verdict = &verdict
	return ledger.RecordWork(ctx, w.ActionWork)
}
