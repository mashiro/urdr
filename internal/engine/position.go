package engine

import (
	"context"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// EventKey resolves a single canonical position on this database.
// An empty position selects the first failure for SkipFailed.
func EventKey(ctx context.Context, db store.Store, position string) (store.EventKey, error) {
	if position == "" {
		return store.EventKey{}, nil
	}
	source, err := db.Source(ctx)
	if err != nil {
		return store.EventKey{}, Failure(err)
	}
	local, err := store.LocalPosition(source, position)
	if err == nil {
		key, parseErr := store.ParseEventKey(local)
		if parseErr == nil && int(key.Shard) < db.Shards() && store.ScopePosition(source, key.String()) == position {
			return key, nil
		}
	}
	return store.EventKey{}, connect.NewError(connect.CodeInvalidArgument, "invalid event position")
}
