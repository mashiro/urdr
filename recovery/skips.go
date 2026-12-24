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
type SkipLedger interface {
	PrepareSkip(context.Context, ViewSkip) error
	FinishSkip(context.Context, ViewSkip, SkipResult) error
	VisitSkips(context.Context, func(ViewSkip, SkipResult) error) error
}

// SkipDirectory is a SkipLedger in an existing private directory outside
// the backup set. All operators need the same filesystem, with atomic hard
// links and durable sync of files and directories. Never remove records.
type SkipDirectory string

type skipEntry struct {
	Request ViewSkip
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
func (d SkipDirectory) PrepareSkip(ctx context.Context, s ViewSkip) error {
	return d.write(ctx, s, Preparing)
}

// FinishSkip fixes the result once for all recovery attempts.
func (d SkipDirectory) FinishSkip(ctx context.Context, s ViewSkip, r SkipResult) error {
	if r != Applied && r != Omitted {
		return connect.NewError(connect.CodeInvalidArgument, "expected a final View result")
	}
	return d.write(ctx, s, r)
}

func (d SkipDirectory) open() (*os.Root, error) {
	if !filepath.IsAbs(string(d)) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "need an absolute skip directory")
	}
	return os.OpenRoot(string(d))
}

func (d SkipDirectory) write(ctx context.Context, s ViewSkip, r SkipResult) error {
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
	key := s.key()
	if r != Preparing {
		original, err := readSkip(root, key)
		if err != nil {
			return err
		}
		if original.Request != s {
			return skipConflict()
		}
		key += ".result"
	}
	e := skipEntry{s, r}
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
		existing, err := readSkip(root, key)
		if err != nil {
			return err
		}
		if existing != e {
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

func readSkip(root *os.Root, key string) (skipEntry, error) {
	b, err := root.ReadFile(key)
	if err != nil {
		return skipEntry{}, err
	}
	if len(b) <= sha256.Size {
		return skipEntry{}, invalidSkip()
	}
	sum := sha256.Sum256(b[sha256.Size:])
	var e skipEntry
	if !bytes.Equal(sum[:], b[:sha256.Size]) || json.Unmarshal(b[sha256.Size:], &e) != nil || e.Request.validate() != nil {
		return skipEntry{}, invalidSkip()
	}
	expected := e.Request.key()
	switch e.Result {
	case Applied, Omitted:
		expected += ".result"
	case Preparing:
	default:
		return skipEntry{}, invalidSkip()
	}
	if key != expected {
		return skipEntry{}, invalidSkip()
	}
	return e, nil
}

// VisitSkips visits each operation once, including incomplete attempts.
// Stop operators before recovery so that the set cannot change during a scan.
func (d SkipDirectory) VisitSkips(ctx context.Context, visit func(ViewSkip, SkipResult) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := d.open()
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "skip-") {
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
		e, err := readSkip(root, name)
		if err != nil {
			return err
		}
		result, err := readSkip(root, name+".result")
		if err == nil {
			if result.Request != e.Request {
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
