package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"reflect"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// Erasure is an operation that erases one stream from a Cell and from the
// tables of its tracked Views.
type Erasure struct {
	// Source and Epoch say in which history the operation began.
	Source, Epoch string
	// Operation is unique in the source for good, also across restores.
	Operation            string
	StreamType, StreamID string
	// Views are the names of the tracked Views that take part, in order.
	Views []string
}

// ErasureResult is how far an ErasureLedger knows an operation to be.
type ErasureResult string

const (
	// ErasurePreparing says that nothing is erased yet. The operation can have
	// been decided in the Cell either way.
	ErasurePreparing ErasureResult = "preparing"
	// ErasureDecided says that the stream is erased, or has to be. It is final.
	ErasureDecided ErasureResult = "decided"
	// ErasureAborted says that the operation erased nothing and never will. It is
	// final.
	ErasureAborted ErasureResult = "aborted"
)

// ErasureLedger remembers the erasures of a Cell when the Cell or a database of
// the application goes back to a backup. Without it a restore brings an erased
// stream back. It must survive the loss of every database that it protects, and
// no backup may take it back to an earlier state. Never remove an entry. Each
// call is durable when it returns nil, and safe to repeat after an error.
//
// An App with urdr.WithErasureLedger writes to it. Storage.Reconcile reads it.
type ErasureLedger interface {
	// PrepareErasure records the operation before it is decided. It fails with
	// AlreadyExists when the ledger has another operation with this ID in the
	// source, or when this one has ended.
	PrepareErasure(ctx context.Context, e Erasure) error
	// FinishErasure records ErasureDecided or ErasureAborted. It fails with
	// NotFound when the operation is not prepared, and with AlreadyExists when it
	// ended with the other result.
	FinishErasure(ctx context.Context, e Erasure, result ErasureResult) error
	// VisitErasures calls visit once for each operation of every source, with its
	// last result. An operation that begins meanwhile can be left out.
	VisitErasures(ctx context.Context, visit func(Erasure, ErasureResult) error) error
}

// ErasureDirectory is an ErasureLedger in an existing private directory. All
// processes that erase and all recovery hosts must see the same directory, with
// atomic hard links and durable sync of files and directories. Keep it outside
// the backup set.
type ErasureDirectory string

type erasureEntry struct {
	Erasure Erasure
	Result  ErasureResult
}

func (e Erasure) key() string {
	id, err := json.Marshal([]string{e.Source, e.Operation})
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("erasure-%x", sha256.Sum256(id))
}

func (e Erasure) validate() error {
	for _, value := range append([]string{e.Source, e.Operation, e.StreamType, e.StreamID}, e.Views...) {
		if value == "" || !utf8.ValidString(value) {
			return connect.NewError(connect.CodeInvalidArgument, "recovery: an erasure needs a source, an operation, a stream and valid View names")
		}
	}
	if !store.ValidEpoch(e.Epoch) {
		return connect.NewError(connect.CodeInvalidArgument, "recovery: an erasure needs the epoch in which it began")
	}
	return nil
}

func (e Erasure) same(o Erasure) bool {
	e.Views, o.Views = append([]string{}, e.Views...), append([]string{}, o.Views...)
	return reflect.DeepEqual(e, o)
}

const finished = ".result"

// PrepareErasure implements ErasureLedger.
func (d ErasureDirectory) PrepareErasure(ctx context.Context, e Erasure) error {
	if err := e.validate(); err != nil {
		return err
	}
	return withLedger(ctx, string(d), func(root *os.Root) error {
		if err := writeErasure(root, e.key(), erasureEntry{e, ErasurePreparing}); err != nil {
			return err
		}
		if _, ended, err := readErasure(root, e.key()+finished); err != nil || !ended {
			return err
		}
		return connect.Errorf(connect.CodeAlreadyExists, "recovery: the erasure %q has ended", e.Operation)
	})
}

// FinishErasure implements ErasureLedger.
func (d ErasureDirectory) FinishErasure(ctx context.Context, e Erasure, result ErasureResult) error {
	if err := e.validate(); err != nil {
		return err
	}
	if result != ErasureDecided && result != ErasureAborted {
		return connect.Errorf(connect.CodeInvalidArgument, "recovery: %q does not end an erasure", result)
	}
	return withLedger(ctx, string(d), func(root *os.Root) error {
		prepared, found, err := readErasure(root, e.key())
		switch {
		case err != nil:
			return err
		case !found:
			return connect.Errorf(connect.CodeNotFound, "recovery: the erasure %q is not prepared", e.Operation)
		case !prepared.Erasure.same(e):
			return otherErasure(e)
		}
		return writeErasure(root, e.key()+finished, erasureEntry{e, result})
	})
}

// VisitErasures implements ErasureLedger.
func (d ErasureDirectory) VisitErasures(ctx context.Context, visit func(Erasure, ErasureResult) error) error {
	return withLedger(ctx, string(d), func(root *os.Root) error {
		files, err := fs.ReadDir(root.FS(), ".")
		if err != nil {
			return err
		}
		for _, f := range files {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !strings.HasPrefix(f.Name(), "erasure-") {
				continue
			}
			key, result := strings.CutSuffix(f.Name(), finished)
			e, found, err := readErasure(root, key)
			if err != nil {
				return err
			}
			if !found { // The result alone does not say what else is lost.
				return damagedErasure(f.Name())
			}
			if result {
				continue // It comes with its preparation.
			}
			if end, ended, err := readErasure(root, key+finished); err != nil {
				return err
			} else if ended {
				if !end.Erasure.same(e.Erasure) {
					return damagedErasure(f.Name())
				}
				e = end
			}
			if err := visit(e.Erasure, e.Result); err != nil {
				return err
			}
		}
		return nil
	})
}

func otherErasure(e Erasure) error {
	return connect.Errorf(connect.CodeAlreadyExists, "recovery: the ledger has another erasure %q, or another result of it", e.Operation)
}

func damagedErasure(name string) error {
	return connect.Errorf(connect.CodeDataLoss, "recovery: the entry %s of the erasure ledger is damaged", name)
}

// writeErasure succeeds when the same entry is there already.
func writeErasure(root *os.Root, name string, e erasureEntry) error {
	err := writeLedgerFile(root, name, e)
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	stored, _, err := readErasure(root, name)
	if err != nil {
		return err
	}
	if stored.Result != e.Result || !stored.Erasure.same(e.Erasure) {
		return otherErasure(e.Erasure)
	}
	return nil
}

func readErasure(root *os.Root, name string) (e erasureEntry, found bool, err error) {
	if found, err := readLedgerFile(root, name, &e); err != nil || !found {
		return e, false, err
	}
	want := e.Erasure.key()
	if e.Result != ErasurePreparing {
		want += finished
	}
	if e.Erasure.validate() != nil || name != want {
		return e, false, damagedErasure(name)
	}
	return e, true, nil
}
