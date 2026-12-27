package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"
)

const (
	// preparing records intent. It is never evidence of a committed skip.
	preparing = "preparing"
	// omitted means that the Cell has committed the skip.
	omitted = "omitted"
)

// SkipDirectory is an ActionSkipLedger in an existing private directory outside
// the backup set. All operators need the same filesystem, with atomic hard
// links and durable sync of files and directories. Never remove records.
type SkipDirectory string

// Identity returns the stable identity of this directory. The first call
// creates it, also in a directory that already has records.
func (d SkipDirectory) Identity(ctx context.Context) (string, error) {
	return ledgerIdentity(ctx, string(d))
}

type skipEntry struct {
	Request ActionSkip
	Result  string
}

func (d SkipDirectory) open() (*os.Root, error) {
	if !filepath.IsAbs(string(d)) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "need an absolute skip directory")
	}
	return os.OpenRoot(string(d))
}

func writeSkip(ctx context.Context, d SkipDirectory, ledger string, s ActionSkip, r string) error {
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
	if r != preparing {
		original, err := readSkip(root, key)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(original.Request, s) {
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
	case omitted:
		expected += ".result"
	case preparing:
	default:
		return skipEntry{}, invalidSkip()
	}
	if key != expected {
		return skipEntry{}, invalidSkip()
	}
	return e, nil
}

func visitSkips(ctx context.Context, d SkipDirectory, ledger string, visit func(ActionSkip, string) error) error {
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
		if !strings.HasPrefix(name, skipPrefix) {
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
