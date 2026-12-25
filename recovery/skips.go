package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"

	"github.com/mashiro/urdr/store"
)

// ViewSkip identifies a pinned event. Generation is the internal ID issued
// by the application's database. Operation must be unique across recoveries.
type ViewSkip struct {
	Source, Epoch, Operation, View, Generation, Position string
}

// SkipResult is the durable state of an operator's request.
type SkipResult string

const (
	// Preparing records intent. It is never evidence of a committed update.
	Preparing SkipResult = "preparing"
	// Applied means an ordinary update won the race with the operator.
	Applied SkipResult = "applied"
	// Omitted means the prohibition committed first.
	Omitted SkipResult = "omitted"
)

// SkipLedger survives rollback of both the Cell and application databases.
// Repeating a write succeeds only with identical arguments. Call PrepareSkip
// after pinning the event and before touching the application's database.
// Call FinishSkip only after that database confirms its result. If either
// answer is uncertain, repeat that write before continuing. PrepareSkip
// may return AlreadyExists only if another identity permanently owns
// this operation ID and the requested preparation has never succeeded.
// For each write or visit, verify the supplied ledger ID against the
// opened storage before using it, even if a scan would be empty.
type SkipLedger interface {
	// Identity names this ledger for good. An empty replacement has another one.
	Identity(context.Context) (string, error)
	PrepareSkip(context.Context, string, ViewSkip) error
	FinishSkip(context.Context, string, ViewSkip, SkipResult) error
	VisitSkips(context.Context, string, func(ViewSkip, SkipResult) error) error
}

// SkipDirectory is a SkipLedger in an existing private directory outside
// the backup set. All operators need the same filesystem, with atomic hard
// links and durable sync of files and directories. Never remove records.
type SkipDirectory string

// Identity returns the stable identity of this directory. The first call
// creates it, also in a directory that already has records.
func (d SkipDirectory) Identity(ctx context.Context) (string, error) {
	return ledgerIdentity(ctx, string(d))
}

type skipIdentity interface {
	ViewSkip | ActionSkip
	key() string
	validate() error
}

type skipEntry[T skipIdentity] struct {
	Request T
	Result  SkipResult
}

func (s ViewSkip) key() string { return fmt.Sprintf("skip-%x", sha256.Sum256([]byte(s.Operation))) }

func (s ViewSkip) validate() error {
	for _, value := range []string{s.Source, s.Operation, s.View, s.Generation, s.Position} {
		if value == "" || !utf8.ValidString(value) {
			return connect.NewError(connect.CodeInvalidArgument, "missing or invalid skip identity")
		}
	}
	if !store.ValidEpoch(s.Epoch) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid skip epoch")
	}
	return nil
}

// PrepareSkip binds the operation ID to one event of one generation.
func (d SkipDirectory) PrepareSkip(ctx context.Context, ledger string, s ViewSkip) error {
	return writeSkip(ctx, d, ledger, s, Preparing)
}

// FinishSkip fixes the result once for all recovery attempts.
func (d SkipDirectory) FinishSkip(ctx context.Context, ledger string, s ViewSkip, r SkipResult) error {
	if r != Applied && r != Omitted {
		return connect.NewError(connect.CodeInvalidArgument, "expected a final View result")
	}
	return writeSkip(ctx, d, ledger, s, r)
}

func (d SkipDirectory) open() (*os.Root, error) {
	if !filepath.IsAbs(string(d)) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "need an absolute skip directory")
	}
	return os.OpenRoot(string(d))
}

func writeSkip[T skipIdentity](ctx context.Context, d SkipDirectory, ledger string, s T, r SkipResult) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.validate(); err != nil {
		return err
	}
	root, err := d.open()
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err := checkLedger(root, ledger); err != nil {
		return err
	}
	key := s.key()
	if r != Preparing {
		original, err := readSkip[T](root, key)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(original.Request, s) {
			return skipConflict()
		}
		key += ".result"
	}
	e := skipEntry[T]{s, r}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	// Publish a fully synced record in one step. A crash before the
	// link can leave a temporary file, which readers ignore.
	temp := ".pending-" + uuid.NewString()
	f, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(temp) }()
	if _, err = f.Write(append(sum[:], data...)); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err != nil {
		return err
	} else if closeErr != nil {
		return closeErr
	}
	if err = root.Link(temp, key); errors.Is(err, fs.ErrExist) {
		existing, err := readSkip[T](root, key)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(existing, e) {
			return skipConflict()
		}
	} else if err != nil {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}

func skipConflict() error {
	return connect.NewError(connect.CodeAlreadyExists, "the skip operation already has a different request or result")
}
func invalidSkip() error { return connect.NewError(connect.CodeDataLoss, "damaged skip ledger entry") }

func readSkip[T skipIdentity](root *os.Root, key string) (skipEntry[T], error) {
	b, err := root.ReadFile(key)
	if err != nil {
		return skipEntry[T]{}, err
	}
	if len(b) <= sha256.Size {
		return skipEntry[T]{}, invalidSkip()
	}
	sum := sha256.Sum256(b[sha256.Size:])
	var e skipEntry[T]
	if !bytes.Equal(sum[:], b[:sha256.Size]) || json.Unmarshal(b[sha256.Size:], &e) != nil || e.Request.validate() != nil {
		return skipEntry[T]{}, invalidSkip()
	}
	expected := e.Request.key()
	switch e.Result {
	case Applied, Omitted:
		expected += ".result"
	case Preparing:
	default:
		return skipEntry[T]{}, invalidSkip()
	}
	if key != expected {
		return skipEntry[T]{}, invalidSkip()
	}
	return e, nil
}

// VisitSkips visits each operation once, including incomplete attempts.
// Stop operators before recovery so that the set cannot change during a scan.
func (d SkipDirectory) VisitSkips(ctx context.Context, ledger string, visit func(ViewSkip, SkipResult) error) error {
	return visitSkips(ctx, d, ledger, "skip-", visit)
}

func visitSkips[T skipIdentity](ctx context.Context, d SkipDirectory, ledger, prefix string, visit func(T, SkipResult) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := d.open()
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err := checkLedger(root, ledger); err != nil {
		return err
	}
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if base, ok := strings.CutSuffix(name, ".result"); ok {
			if _, err := root.Stat(base); errors.Is(err, fs.ErrNotExist) {
				return invalidSkip()
			} else if err != nil {
				return err
			}
			continue
		}
		e, err := readSkip[T](root, name)
		if err != nil {
			return err
		}
		result, err := readSkip[T](root, name+".result")
		if err == nil {
			if !reflect.DeepEqual(result.Request, e.Request) {
				return invalidSkip()
			}
			e = result
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err := visit(e.Request, e.Result); err != nil {
			return err
		}
	}
	return nil
}
