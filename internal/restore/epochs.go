package restore

import (
	"context"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// Reserve spends a name before any storage transaction. Only a storage
// already isolated in this epoch may finish an interrupted reservation.
func Reserve(ctx context.Context, registry recovery.EpochRegistry, epoch string) (bool, error) {
	if !store.ValidEpoch(epoch) {
		return false, connect.NewError(connect.CodeInvalidArgument, "recovery: invalid epoch: use recovery.NewEpoch")
	}
	if registry == nil {
		return false, refuse("missing external epoch registry")
	}
	return registry.Reserve(ctx, epoch)
}

// Activate permits at most one isolated copy to resume, including when
// the backup was made during isolation. Verify the approval first.
func Activate(ctx context.Context, registry recovery.EpochRegistry, epoch string) error {
	if registry == nil {
		return refuse("missing external epoch registry")
	}
	ok, err := registry.Activate(ctx, epoch)
	if err != nil {
		return err
	}
	if !ok {
		return refuse("the epoch already had an opening attempt: isolate in a new epoch")
	}
	return nil
}
