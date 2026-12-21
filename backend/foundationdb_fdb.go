//go:build fdb

package backend

import (
	"context"
	"slices"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/foundationdb"
)

// Open checks ctx before the synchronous bind, which ctx cannot interrupt,
// and returns an App. The Go binding shares database handles in
// the process, so App.Close closes the Cell without closing the shared handle.
func (f FoundationDB) Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, error) {
	client, err := f.OpenCell(ctx)
	if err != nil {
		return nil, err
	}
	return urdr.New(client, append(slices.Clip(opts), urdr.WithCloser(client))...), nil
}

// OpenCell binds a FoundationDB domain and returns a caller-owned cell.
func (f FoundationDB) OpenCell(ctx context.Context) (urdr.Cell, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return foundationdb.OpenWithOptions(f.ClusterFile, f.Domain, f.Source, f.Shards, f.StreamTypes, f.Options...)
}
