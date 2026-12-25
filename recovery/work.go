package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// ActionWork records one committed choice, attempt or decision. Its key
// belongs to a processing ID and event, even if ownership later changes.
type ActionWork struct {
	Group                                     *v.GroupContract
	Ledger, Source, Subscriber, Contract, Key string
	Step                                      *v.ActionStep
	Effect                                    *v.EffectRecord
	// Verdict is set on the entries of ReconcileWork. Such an entry repeats
	// the last choice, attempt or decision that the operator knew.
	Verdict *WorkVerdict
}

// WorkLedger must retain each fact outside the backup, durably and without
// replacement. During recovery, fence writers and visit in stable order.
// Group entries by key, in ascending attempt order with the decision after
// the attempts and the verdicts last. A decision can come without the start of
// its attempt. A key can have a verdict for each gap and each fact.
type WorkLedger interface {
	Identity(context.Context) (string, error)
	RecordWork(context.Context, ActionWork) error
	VisitWork(context.Context, func(ActionWork) error) error
}

// WorkDirectory stores private requests and decisions on a shared filesystem
// with the same durability requirements as TimerDirectory.
type WorkDirectory string

// Identity returns the stable identity of this directory.
func (d WorkDirectory) Identity(ctx context.Context) (string, error) {
	return ledgerIdentity(ctx, string(d))
}

type workFile struct {
	Group                                     []byte
	Ledger, Source, Subscriber, Contract, Key string
	Step                                      bool
	Data                                      []byte
	Verdict                                   *WorkVerdict `json:",omitempty"`
}

func invalidWork() error {
	return connect.NewError(connect.CodeDataLoss, "inconsistent Action work evidence")
}

func (w ActionWork) file() (string, workFile, error) {
	if w.Group == nil || w.Source == "" || w.Subscriber == "" || w.Contract == "" || w.Ledger == "" || w.Key == "" || (w.Step == nil) == (w.Effect == nil) {
		return "", workFile{}, invalidWork()
	}
	var message proto.Message
	var position, suffix string
	if w.Step != nil {
		if !w.Step.HasValue() {
			return "", workFile{}, invalidWork()
		}
		message, position, suffix = w.Step, w.Step.GetPosition(), "step"
	} else {
		if w.Effect.GetAttempt() == 0 || w.Effect.GetSend() == nil {
			return "", workFile{}, invalidWork()
		}
		message, position = w.Effect, w.Effect.GetSend().GetPosition()
		suffix = fmt.Sprintf("%020d", w.Effect.GetAttempt())
		if w.Effect.HasDecision() {
			suffix = "decision"
		}
	}
	p, err := store.ParsePosition(position)
	if err != nil || p.Source != w.Source {
		return "", workFile{}, invalidWork()
	}
	if w.Verdict != nil {
		if !w.Verdict.valid() {
			return "", workFile{}, invalidWork()
		}
		// The names of a directory are sorted, and these come last.
		suffix = fmt.Sprintf("verdict-%s-%s", w.Verdict.Gap, suffix)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil {
		return "", workFile{}, err
	}
	name := fmt.Sprintf("work-%x-%s", sha256.Sum256([]byte(w.Key)), suffix)
	group, err := (proto.MarshalOptions{Deterministic: true}).Marshal(w.Group)
	if err != nil {
		return "", workFile{}, err
	}
	return name, workFile{Group: group, Ledger: w.Ledger, Source: w.Source, Subscriber: w.Subscriber, Contract: w.Contract, Key: w.Key, Step: w.Step != nil, Data: raw, Verdict: w.Verdict}, nil
}

func (f workFile) decode(name string) (ActionWork, error) {
	w := ActionWork{Group: new(v.GroupContract), Ledger: f.Ledger, Source: f.Source, Subscriber: f.Subscriber, Contract: f.Contract, Key: f.Key, Verdict: f.Verdict}
	var message proto.Message
	if f.Step {
		w.Step = new(v.ActionStep)
		message = w.Step
	} else {
		w.Effect = new(v.EffectRecord)
		message = w.Effect
	}
	if proto.Unmarshal(f.Group, w.Group) != nil || proto.Unmarshal(f.Data, message) != nil {
		return ActionWork{}, invalidWork()
	}
	if key, _, err := w.file(); err != nil || key != name {
		return ActionWork{}, invalidWork()
	}
	return w, nil
}

func checkLedger(root *os.Root, want string) error {
	var id string
	found, err := readLedgerFile(root, ledgerKey, &id)
	if err != nil {
		return err
	}
	if !found || id == "" || id != want {
		return connect.NewError(connect.CodeFailedPrecondition, "Action work ledger changed")
	}
	return nil
}

// RecordWork publishes one immutable fact. A new owner can confirm the same
// fact without replacing the original owner's name or contract.
func (d WorkDirectory) RecordWork(ctx context.Context, w ActionWork) error {
	name, f, err := w.file()
	if err != nil {
		return err
	}
	return withLedger(ctx, string(d), func(root *os.Root) error {
		if err := checkLedger(root, w.Ledger); err != nil {
			return err
		}
		if err := writeLedgerFile(root, name, f); !errors.Is(err, fs.ErrExist) {
			return err
		}
		var old workFile
		ok, err := readLedgerFile(root, name, &old)
		if err != nil {
			return err
		}
		if !ok || old.Key != f.Key || old.Source != f.Source || old.Ledger != f.Ledger || old.Step != f.Step || !bytes.Equal(old.Data, f.Data) {
			return invalidWork()
		}
		// A valid checksum alone does not bind the record to this file.
		if _, err := old.decode(name); err != nil {
			return err
		}
		if w.Verdict != nil && *old.Verdict != *w.Verdict {
			return connect.NewError(connect.CodeAlreadyExists, "the Action work ledger already has another verdict about this entry")
		}
		return nil
	})
}

// VisitWork reads the attempts of each key in order, then its decision and
// its verdicts.
func (d WorkDirectory) VisitWork(ctx context.Context, visit func(ActionWork) error) error {
	return withLedger(ctx, string(d), func(root *os.Root) error {
		entries, err := fs.ReadDir(root.FS(), ".")
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !strings.HasPrefix(entry.Name(), "work-") {
				continue
			}
			var f workFile
			ok, err := readLedgerFile(root, entry.Name(), &f)
			if err != nil {
				return err
			}
			if !ok {
				return invalidWork()
			}
			w, err := f.decode(entry.Name())
			if err != nil {
				return err
			}
			if err := visit(w); err != nil {
				return err
			}
		}
		return nil
	})
}
