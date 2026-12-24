package recovery

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// EpochRegistry is shared by all recoveries of the same source. It must
// survive loss or rollback of every database it protects. Never remove
// entries. Each operation returns true exactly once, after its change is
// durable, and false for a duplicate. An error may leave the name spent.
type EpochRegistry interface {
	// Reserve records a new epoch before the Cell can use it.
	Reserve(ctx context.Context, epoch string) (bool, error)
	// Activate consumes a reservation before opening the isolated Cell.
	// It fails if the reservation does not exist.
	Activate(ctx context.Context, epoch string) (bool, error)
}

// EpochDirectory implements EpochRegistry in an existing private directory.
// All recovery hosts must see the same directory, with atomic directory
// creation and durable directory sync. Keep it outside the backup set.
type EpochDirectory string

// Reserve creates the directory of one epoch.
func (d EpochDirectory) Reserve(ctx context.Context, epoch string) (bool, error) {
	return d.claim(ctx, epoch, false)
}

// Activate marks the epoch as used even if the Cell subsequently fails to open.
func (d EpochDirectory) Activate(ctx context.Context, epoch string) (bool, error) {
	return d.claim(ctx, epoch, true)
}

func (d EpochDirectory) claim(ctx context.Context, epoch string, activate bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !store.ValidEpoch(epoch) || !filepath.IsAbs(string(d)) {
		return false, connect.NewError(connect.CodeInvalidArgument, "recovery: need a valid epoch and absolute registry path")
	}
	parent, name := string(d), "epoch-"+epoch
	if activate {
		parent, name = filepath.Join(parent, name), "active"
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return false, err
	}
	defer func() { _ = root.Close() }()
	dir, err := root.Open(".")
	if err != nil {
		return false, err
	}
	defer func() { _ = dir.Close() }()
	err = root.Mkdir(name, 0700)
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return false, err
	}
	// Also sync a competing creation before reporting a duplicate.
	if e := dir.Sync(); e != nil {
		return false, e
	}
	return err == nil, nil
}
