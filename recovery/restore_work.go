package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/cellatomic"
)

// WorkReview binds one recovery operation to a complete set of external
// records. Done counts the entries confirmed in the isolated database.
type WorkReview struct {
	Epoch, Operation, Ledger, Digest string
	Count, Done                      int
}

// WorkPage carries one entry of a reviewed manifest. Only RestoreWork
// builds pages. A lost reply can be retried from the beginning.
type WorkPage struct {
	source string
	review WorkReview
	entry  ActionWork
}

// Review identifies the original source and the progress after this page.
func (p WorkPage) Review() (string, WorkReview) { return p.source, p.review }

// Entry returns the choice or decision to install under its original key.
func (p WorkPage) Entry() ActionWork { return p.entry }

// Position returns the original event of the Step or send.
func (w ActionWork) Position() string {
	if w.Step != nil {
		return w.Step.GetPosition()
	}
	return w.Effect.GetSend().GetPosition()
}

// RestoreWork restores Steps and decided sends during isolation. Fence
// writers to the ledger and verify that it covers the entire interval since
// the backup. Use one operation ID per ledger and epoch.
func RestoreWork(ctx context.Context, s Storage, epoch, operation string, ledger WorkLedger) error {
	if ledger == nil || !cellatomic.ValidName(operation) {
		return connect.NewError(connect.CodeInvalidArgument, "need the Action work ledger and a recovery operation ID")
	}
	report, err := s.Inspect(ctx)
	if err != nil {
		return err
	}
	id, err := ledger.Identity(ctx)
	if err != nil {
		return err
	}
	if _, ok := report.Work[id]; !ok || epoch != report.Epoch || epoch == "" {
		return connect.NewError(connect.CodeFailedPrecondition, "the Action ledger or restore epoch does not match the backup")
	}
	// Keep only a digest per key. A second scan checks each entry before
	// committing it. An interrupted import stays private until Resume.
	var manifest [][sha256.Size]byte
	hash := sha256.New()
	err = visitWork(ctx, ledger, id, report.Source, "", func(w ActionWork, sum [sha256.Size]byte) error {
		if w.Effect != nil && !w.Effect.HasDecision() {
			return connect.Errorf(connect.CodeFailedPrecondition, "confirm the outcome of %q at its destination before restoring", w.Key)
		}
		manifest = append(manifest, sum)
		hash.Write(sum[:])
		return nil
	})
	if err != nil {
		return err
	}
	review := WorkReview{Epoch: epoch, Operation: operation, Ledger: id, Digest: hex.EncodeToString(hash.Sum(nil)), Count: len(manifest)}
	if review.Count == 0 {
		return s.RestorePage(ctx, WorkPage{source: report.Source, review: review})
	}
	err = visitWork(ctx, ledger, id, report.Source, "", func(w ActionWork, sum [sha256.Size]byte) error {
		if review.Done >= review.Count || sum != manifest[review.Done] {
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

// FindWork returns the last entry after checking all attempts for the key.
func FindWork(ctx context.Context, ledger WorkLedger, source, key string) (ActionWork, error) {
	var entry ActionWork
	if ledger == nil || source == "" || key == "" {
		return entry, connect.NewError(connect.CodeInvalidArgument, "need a ledger, source and Action key")
	}
	id, err := ledger.Identity(ctx)
	if err != nil {
		return entry, err
	}
	err = visitWork(ctx, ledger, id, source, key, func(w ActionWork, _ [sha256.Size]byte) error { entry = w; return nil })
	if err == nil && entry.Key == "" {
		return entry, connect.NewError(connect.CodeNotFound, "no evidence of this Action key")
	}
	return entry, err
}

// A decision is evidence of the last attempt only if every start is present.
func visitWork(ctx context.Context, ledger WorkLedger, id, source, key string, visit func(ActionWork, [sha256.Size]byte) error) error {
	seen := map[string]bool{}
	var last ActionWork
	hash := sha256.New()
	enc := json.NewEncoder(hash)
	emit := func() error {
		if last.Key == "" {
			return nil
		}
		return visit(last, [sha256.Size]byte(hash.Sum(nil)))
	}
	err := ledger.VisitWork(ctx, func(w ActionWork) error {
		if w.Source != source || key != "" && w.Key != key {
			return nil
		}
		if w.Ledger != id {
			return invalidWork()
		}
		_, file, err := w.file()
		if err != nil {
			return err
		}
		if last.Key != w.Key {
			if seen[w.Key] {
				return invalidWork()
			}
			if err := emit(); err != nil {
				return err
			}
			seen[w.Key] = true
			hash.Reset()
			last = ActionWork{}
		} else if w.Step != nil || last.Step != nil || last.Effect.HasDecision() ||
			w.Subscriber != last.Subscriber || w.Contract != last.Contract || !proto.Equal(w.Group, last.Group) ||
			!proto.Equal(w.Effect.GetSend(), last.Effect.GetSend()) {
			return invalidWork()
		}
		if w.Effect != nil {
			want := last.Effect.GetAttempt()
			if !w.Effect.HasDecision() {
				want++
			}
			if w.Effect.GetAttempt() != want {
				return invalidWork()
			}
		}
		if err := enc.Encode(file); err != nil {
			return err
		}
		last = w
		return nil
	})
	if err != nil {
		return err
	}
	return emit()
}
