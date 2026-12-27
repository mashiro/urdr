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

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"
)

// ledgerKey names the file with the identity of the ledger.
const ledgerKey = "ledger"

func ledgerIdentity(ctx context.Context, d string) (id string, err error) {
	err = withLedger(ctx, d, func(root *os.Root) error {
		if found, err := readLedgerFile(root, ledgerKey, &id); found || err != nil {
			return err
		}
		if err := writeLedgerFile(root, ledgerKey, uuid.NewString()); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		_, err := readLedgerFile(root, ledgerKey, &id)
		return err
	})
	if err == nil && id == "" {
		err = connect.NewError(connect.CodeDataLoss, "missing ledger identity")
	}
	return id, err
}

func withLedger(ctx context.Context, d string, use func(*os.Root) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(d) {
		return connect.NewError(connect.CodeInvalidArgument, "need an absolute directory for the ledger")
	}
	root, err := os.OpenRoot(d)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return use(root)
}

// writeLedgerFile publishes a complete file in one step and syncs the directory,
// also when the file is there already. A crash can leave a temporary file, which
// readers ignore.
func writeLedgerFile(root *os.Root, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	temp := ".pending-" + uuid.NewString()
	f, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(temp) }()
	if _, err = f.Write(append(sum[:], data...)); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	linked := root.Link(temp, key)
	if linked != nil && !errors.Is(linked, fs.ErrExist) {
		return linked
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if err := dir.Sync(); err != nil {
		return err
	}
	return linked
}

func readLedgerFile(root *os.Root, key string, value any) (bool, error) {
	b, err := root.ReadFile(key)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if len(b) <= sha256.Size {
		return false, connect.NewError(connect.CodeDataLoss, "damaged ledger file")
	}
	sum := sha256.Sum256(b[sha256.Size:])
	if !bytes.Equal(sum[:], b[:sha256.Size]) || json.Unmarshal(b[sha256.Size:], value) != nil {
		return false, connect.NewError(connect.CodeDataLoss, "damaged ledger file")
	}
	return true, nil
}

func checkLedger(root *os.Root, want string) error {
	var id string
	found, err := readLedgerFile(root, ledgerKey, &id)
	if err != nil {
		return err
	}
	if !found || id == "" || id != want {
		return connect.NewError(connect.CodeFailedPrecondition, "the ledger changed")
	}
	return nil
}
