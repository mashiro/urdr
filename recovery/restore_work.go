package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// WorkReview binds one recovery operation to a complete set of external
// records. Done counts the entries confirmed in the isolated database, and
// Reconciled those of them that an operator accounted for with ReconcileWork.
type WorkReview struct {
	Epoch, Operation, Ledger, Digest string
	Count, Done                      int
	Reconciled                       int `json:",omitempty"`
}

// WorkPage carries one entry of a reviewed manifest. Only RestoreWork
// builds pages. A lost reply can be retried from the beginning.
type WorkPage struct {
	source string
	review WorkReview
	entry  workEntry
}

// Review identifies the original source and the progress after this page.
func (p WorkPage) Review() (string, WorkReview) { return p.source, p.review }

// Entry returns the choice or decision to install under its original key. It
// names the owner and contract of the first attempt.
func (p WorkPage) Entry() ActionWork { return p.entry.ActionWork }

// Reconciled reports whether an operator accounted for the entry with the gap.
func (p WorkPage) Reconciled(gap WorkGap) bool { return p.entry.reconciled(gap) }

// Position returns the original event of the Step or send.
func (w ActionWork) Position() string {
	if w.Step != nil {
		return w.Step.GetPosition()
	}
	return w.Effect.GetSend().GetPosition()
}

// workLedger checks that the isolated storage requires the ledger.
func workLedger(ctx context.Context, s Storage, ledger WorkLedger) (*Report, string, error) {
	if ledger == nil {
		return nil, "", connect.NewError(connect.CodeInvalidArgument, "need the Action work ledger")
	}
	report, err := s.Inspect(ctx)
	if err != nil {
		return nil, "", err
	}
	id, err := ledger.Identity(ctx)
	if err != nil {
		return nil, "", err
	}
	if _, ok := report.Work[id]; !ok {
		return nil, "", connect.NewError(connect.CodeFailedPrecondition, "no contract in the backup names this Action ledger: restore a backup from after the Action began to use it")
	}
	return report, id, nil
}

// RestoreWork restores Steps and decided sends during isolation. Fence
// writers to the ledger and verify that it covers the entire interval since
// the backup. Use one operation ID per ledger and epoch. It changes nothing
// while ReviewWork has a finding, or while a send of a retained event has no
// decision.
func RestoreWork(ctx context.Context, s Storage, epoch, operation string, ledger WorkLedger) error {
	if !cellatomic.ValidName(operation) {
		return connect.NewError(connect.CodeInvalidArgument, "need a recovery operation ID")
	}
	report, id, err := workLedger(ctx, s, ledger)
	if err != nil {
		return err
	}
	if epoch != report.Epoch || epoch == "" {
		return connect.NewError(connect.CodeFailedPrecondition, "the restore epoch does not match the backup")
	}
	// Keep only a digest per key. A second scan checks each entry before
	// committing it. An interrupted import stays private until Resume. The
	// first page fixes the digest, so every gap needs its verdict before.
	var manifest [][sha256.Size]byte
	hash := sha256.New()
	err = visitWork(ctx, ledger, id, report.Source, "", func(w workEntry) error {
		gap, err := s.CheckWork(ctx, w.ActionWork)
		if err != nil {
			return err
		}
		if gap != WorkEventLost && w.open() {
			return unconfirmedWork(w.Key)
		}
		if gap != "" && !w.reconciled(gap) {
			return connect.Errorf(connect.CodeFailedPrecondition, "account for %q with ReconcileWork before restoring: %s", w.Key, gap)
		}
		manifest = append(manifest, w.sum)
		hash.Write(w.sum[:])
		return nil
	})
	if err != nil {
		return err
	}
	review := WorkReview{Epoch: epoch, Operation: operation, Ledger: id, Digest: hex.EncodeToString(hash.Sum(nil)), Count: len(manifest)}
	if review.Count == 0 {
		return s.RestorePage(ctx, WorkPage{source: report.Source, review: review})
	}
	err = visitWork(ctx, ledger, id, report.Source, "", func(w workEntry) error {
		if review.Done >= review.Count || w.sum != manifest[review.Done] {
			return invalidWork()
		}
		review.Done++
		return s.RestorePage(ctx, WorkPage{report.Source, review, w})
	})
	if err == nil && review.Done != review.Count {
		return invalidWork()
	}
	return err
}

// FindWork returns the last entry after checking all attempts for the key. It
// names the owner and contract of the first attempt.
func FindWork(ctx context.Context, ledger WorkLedger, source, key string) (ActionWork, error) {
	entry, err := findWork(ctx, ledger, source, key)
	return entry.ActionWork, err
}

func findWork(ctx context.Context, ledger WorkLedger, source, key string) (workEntry, error) {
	var entry workEntry
	if ledger == nil || source == "" || key == "" {
		return entry, connect.NewError(connect.CodeInvalidArgument, "need a ledger, source and Action key")
	}
	id, err := ledger.Identity(ctx)
	if err != nil {
		return entry, err
	}
	err = visitWork(ctx, ledger, id, source, key, func(w workEntry) error { entry = w; return nil })
	if err == nil && entry.Key == "" {
		return entry, connect.NewError(connect.CodeNotFound, "no evidence of this Action key")
	}
	return entry, err
}

// workEntry is all that the ledger knows about one key.
type workEntry struct {
	// ActionWork has the last fact, with the provenance of the first one.
	ActionWork
	verdicts []WorkVerdict
	// sum covers every entry of the key.
	sum [sha256.Size]byte
}

func (w workEntry) reconciled(gap WorkGap) bool {
	return slices.ContainsFunc(w.verdicts, func(v WorkVerdict) bool { return v.Gap == gap })
}

// open reports a send whose outcome nobody recorded.
func (w ActionWork) open() bool { return w.Effect != nil && !w.Effect.HasDecision() }

func unconfirmedWork(key string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "confirm the outcome of %q at its destination before restoring", key)
}

// sameFact ignores who recorded it.
func (w ActionWork) sameFact(o ActionWork) bool {
	return w.Key == o.Key && proto.Equal(w.Step, o.Step) && proto.Equal(w.Effect, o.Effect)
}

// records reports whether the contract of the entry has its processing ID and
// ledger.
func (w ActionWork) records() bool {
	id := w.Effect.GetSend().GetProcessingId()
	if w.Step != nil {
		id = w.Step.GetProcessingId()
	}
	return w.Group.GetWorkLedger() == w.Ledger && slices.ContainsFunc(w.Group.GetHandlers(), func(h *v.GroupHandler) bool { return h.GetProcessingId() == id })
}

// visitWork checks the history of each key. An open send needs every start,
// because the last one is only known then. A decision stands by itself if the
// Action had no ledger before it, and can follow a last start that was not
// copied. A handover cannot move an open attempt, but the next owner can be the
// first to copy the decision. The send keeps the first owner and contract that
// the ledger has.
func visitWork(ctx context.Context, ledger WorkLedger, id, source, key string, visit func(workEntry) error) error {
	seen := map[string]bool{}
	var last workEntry
	hash := sha256.New()
	enc := json.NewEncoder(hash)
	emit := func() error {
		if last.Key == "" {
			return nil
		}
		last.sum = [sha256.Size]byte(hash.Sum(nil))
		return visit(last)
	}
	err := ledger.VisitWork(ctx, func(w ActionWork) error {
		if w.Source != source || key != "" && w.Key != key {
			return nil
		}
		if w.Ledger != id || !w.records() {
			return invalidWork()
		}
		_, file, err := w.file()
		if err != nil {
			return err
		}
		if last.Key != w.Key {
			if seen[w.Key] || w.Verdict != nil {
				return invalidWork()
			}
			if err := emit(); err != nil {
				return err
			}
			seen[w.Key] = true
			hash.Reset()
			last = workEntry{ActionWork: w}
			last.Effect = nil
		} else if w.Verdict == nil && (w.Step != nil || last.Step != nil || last.Effect.HasDecision() || len(last.verdicts) > 0 ||
			!cellatomic.SameSend(w.Effect.GetSend(), last.Effect.GetSend())) {
			return invalidWork()
		}
		if err := enc.Encode(file); err != nil {
			return err
		}
		if w.Verdict != nil {
			// A verdict about an open attempt says nothing about its later decision.
			if w.sameFact(last.ActionWork) {
				last.verdicts = append(last.verdicts, *w.Verdict)
			}
			return nil
		}
		if w.Effect != nil {
			n, before := w.Effect.GetAttempt(), last.Effect.GetAttempt()
			follows := n == before+1 || w.Effect.HasDecision() && (n == before || before == 0)
			if !follows {
				return invalidWork()
			}
			last.Effect = w.Effect
		}
		return nil
	})
	if err != nil {
		return err
	}
	return emit()
}
