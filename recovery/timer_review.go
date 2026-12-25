package recovery

import (
	"cmp"
	"context"
	"slices"

	"connectrpc.com/connect/v2"
)

// TimerVerdict is what the evidence says about a scheduled command from before a
// restore.
type TimerVerdict string

const (
	// VerdictUnfired: no attempt ran the command, and nobody asked to cancel or
	// replace it. An operator can rebook it.
	VerdictUnfired TimerVerdict = "unfired"
	// VerdictCanceled: someone asked to cancel or replace it. It stays void.
	VerdictCanceled TimerVerdict = "canceled"
	// VerdictFired: an attempt may have run the command, and nothing tells how
	// that ended.
	VerdictFired TimerVerdict = "fired"
	// VerdictDecided: the command ran, or it can never run.
	VerdictDecided TimerVerdict = "decided"
	// VerdictUnconfirmed: it was about to be scheduled, and nothing tells
	// whether the Cell accepted that.
	VerdictUnconfirmed TimerVerdict = "unconfirmed"
	// VerdictMissing: the command was scheduled without this ledger.
	VerdictMissing TimerVerdict = "missing"
	// VerdictConflict: the ledger and the Cell contradict each other, or the
	// ledger lost something. Nothing it says about other commands is reliable.
	VerdictConflict TimerVerdict = "conflict"
)

// TimerFinding is the evidence about one scheduled command.
type TimerFinding struct {
	TimerRecord
	Verdict TimerVerdict
	Detail  string
	// Held tells that the restored Cell has the command. Without it, the restore
	// removed the schedule.
	Held bool
	// Last is the operation that replaced this one last, or this one.
	Last string
	// Request is that of a direct reservation which the Cell had accepted.
	Request []byte
	chain   []string
}

func (f *TimerFinding) conflict(detail string) {
	f.Verdict, f.Detail = VerdictConflict, detail
}

// JudgeTimer reads the evidence about one operation. It follows every later
// rebooking, because the last one can have fired in an epoch that another
// restore ended.
func JudgeTimer(ctx context.Context, l TimerLedger, source, operation string) (TimerFinding, error) {
	f := TimerFinding{TimerRecord: TimerRecord{Source: source, Operation: operation}, Last: operation}
	for {
		h, err := l.Timer(ctx, source, f.Last)
		if err != nil {
			return f, err
		}
		if h == nil && len(f.chain) == 0 {
			f.Verdict, f.Detail = VerdictMissing, "the ledger has no record of the command"
			return f, nil
		}
		if h == nil || slices.Contains(f.chain, f.Last) {
			f.conflict("the ledger lost the operation that replaced the command")
			return f, nil
		}
		if len(f.chain) == 0 {
			f.TimerRecord = h.TimerRecord
		}
		f.chain = append(f.chain, f.Last)
		if len(h.Request) > 0 {
			f.Request = h.Request
		}
		switch {
		case h.Decided:
			f.Verdict, f.Detail = VerdictDecided, "the command was decided or can never run"
		case h.Fired:
			f.Verdict, f.Detail = VerdictFired, "an attempt may have run the command"
		case h.Canceled:
			f.Verdict, f.Detail = VerdictCanceled, "the command was canceled, replaced or given up"
		case h.Successor != "":
			f.Last = h.Successor
			continue
		default:
			f.Verdict, f.Detail = VerdictUnfired, "no attempt ran the command"
		}
		return f, nil
	}
}

// CellTimer is what a Cell holds about one scheduled command.
type CellTimer struct {
	// TimerRecord has only Source and Operation once the command ended.
	TimerRecord
	// State is "waiting" or "firing", or how the command ended: "canceled",
	// "fired", "given_up" or "rebooked".
	State     string
	Successor string
	// Ledger is the one that the Cell required for it, if any.
	Ledger string
}

// TimerReview summarizes a comparison of a Cell with its ledger. Put it into the
// Approval.
type TimerReview struct {
	// Ledger and Epoch say what was compared.
	Ledger, Epoch string
	// Unfired counts the commands that can be rebooked, and Ended those that
	// were canceled or decided. Unknown ones need a person who decides.
	Unfired, Ended, Unknown int
	// Conflicts stop Resume.
	Conflicts int
}

func (r *TimerReview) count(f TimerFinding) {
	switch f.Verdict {
	case VerdictUnfired:
		r.Unfired++
	case VerdictCanceled, VerdictDecided:
		r.Ended++
	case VerdictFired, VerdictUnconfirmed, VerdictMissing:
		r.Unknown++
	case VerdictConflict:
		r.Conflicts++
	}
}

// ReviewTimers compares an isolated storage with the ledger of its timers. The
// findings name every command from before the restore that is still open in one
// of them, by operation. It changes nothing.
func ReviewTimers(ctx context.Context, s Storage, l TimerLedger) (*TimerReview, []TimerFinding, error) {
	r, err := s.Inspect(ctx)
	if err != nil {
		return nil, nil, err
	}
	return CompareTimers(ctx, l, *r, func(visit func(CellTimer) error) error { return s.Timers(ctx, visit) })
}

// CompareTimers is ReviewTimers for the timers that a Cell has. Only Source,
// Epoch and TimerLedger of the report count. It leaves out the commands of that
// epoch, which can change meanwhile.
func CompareTimers(ctx context.Context, l TimerLedger, cell Report, timers func(func(CellTimer) error) error) (*TimerReview, []TimerFinding, error) {
	id, err := l.Identity(ctx)
	if err != nil {
		return nil, nil, err
	}
	if cell.TimerLedger != "" && cell.TimerLedger != id {
		return nil, nil, connect.Errorf(connect.CodeFailedPrecondition, "recovery: the Cell records its timers in the ledger %q and not in %q", cell.TimerLedger, id)
	}
	review := &TimerReview{Ledger: id, Epoch: cell.Epoch}
	var findings []TimerFinding
	add := func(f TimerFinding) {
		review.count(f)
		findings = append(findings, f)
	}
	known := map[string]bool{}
	err = timers(func(t CellTimer) error {
		if t.State != "waiting" && t.State != "firing" {
			return compareEnded(ctx, l, id, t, func(f TimerFinding) { known[f.Operation] = true; add(f) })
		}
		known[t.Operation] = true
		if t.Epoch == cell.Epoch {
			return nil
		}
		f, err := JudgeTimer(ctx, l, t.Source, t.Operation)
		if err != nil {
			return err
		}
		switch {
		case f.Verdict == VerdictMissing && t.Ledger == id:
			f.conflict("the ledger lost the record of the command")
		case f.Verdict != VerdictMissing && f.TimerRecord != t.TimerRecord:
			f.conflict("the ledger has another command under the operation")
		}
		f.TimerRecord, f.Held = t.TimerRecord, true
		for _, operation := range f.chain {
			known[operation] = true
		}
		add(f)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	// What the restore removed. A rebooked command counts under its first ID.
	var open []TimerHistory
	replaces := map[string]bool{}
	err = l.VisitTimers(ctx, func(h TimerHistory) error {
		if h.Source != cell.Source {
			return nil
		}
		if h.Successor != "" {
			replaces[h.Successor] = true
		}
		if h.Epoch != cell.Epoch && !h.Canceled && !h.Decided {
			open = append(open, h)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	for _, h := range open {
		if replaces[h.Operation] {
			continue
		}
		f, err := JudgeTimer(ctx, l, h.Source, h.Operation)
		if err != nil {
			return nil, nil, err
		}
		ended := f.Verdict == VerdictCanceled || f.Verdict == VerdictDecided
		if ended || slices.ContainsFunc(append(f.chain, h.Operation), func(operation string) bool { return known[operation] }) {
			continue
		}
		if f.Verdict == VerdictUnfired && f.Request == nil {
			f.Verdict, f.Detail = VerdictUnconfirmed, "the restored Cell does not have the command, and nothing tells whether it ever accepted it"
			if h.Kind != "direct" {
				f.Detail = "the restored Cell does not have the command: its event schedules it again if the restore kept the event"
			}
		}
		add(f)
	}
	slices.SortFunc(findings, func(a, b TimerFinding) int { return cmp.Compare(a.Operation, b.Operation) })
	return review, findings, nil
}

// compareEnded finds what the Cell knows and the ledger does not. That can only
// be when the ledger was restored to an earlier state.
func compareEnded(ctx context.Context, l TimerLedger, id string, t CellTimer, found func(TimerFinding)) error {
	if t.Ledger != id {
		return nil
	}
	h, err := l.Timer(ctx, t.Source, t.Operation)
	if err != nil {
		return err
	}
	agrees := h != nil
	if agrees {
		switch t.State {
		case "canceled", "given_up":
			agrees = h.Canceled
		case "fired":
			agrees = h.Fired
		case "rebooked":
			agrees = h.Successor == t.Successor
		}
	}
	if !agrees {
		f := TimerFinding{TimerRecord: t.TimerRecord, Held: true, Last: t.Operation}
		f.conflict("the Cell has the command as " + t.State + " and the ledger does not")
		found(f)
	}
	return nil
}
