//go:build fdb

package backend

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/foundationdb"
)

// Open checks ctx before the synchronous bind, which ctx cannot interrupt,
// and returns a connected App. The Go binding shares database handles in
// the process, so the App owns nothing and App.Close releases no handle.
func (f FoundationDB) Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client, err := foundationdb.OpenWithOptions(f.ClusterFile, f.Domain, f.Source, f.Shards, f.StreamTypes, f.Options...)
	if err != nil {
		return nil, err
	}
	return urdr.ConnectClient(client, opts...), nil
}
