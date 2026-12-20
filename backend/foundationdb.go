//go:build fdb

package backend

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/foundationdb"
)

// FoundationDB binds a domain to a fixed source, shard count and stream set.
type FoundationDB struct {
	ClusterFile string
	Domain      string
	Source      string
	Shards      int
	StreamTypes []string
	Options     []foundationdb.Option
}

// Open checks cancellation before the synchronous binding call. The client
// exposes no Close method, so the returned cleanup function does nothing.
func (f FoundationDB) Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	client, err := foundationdb.OpenWithOptions(f.ClusterFile, f.Domain, f.Source, f.Shards, f.StreamTypes, f.Options...)
	if err != nil {
		return nil, nil, err
	}
	return urdr.ConnectClient(client, opts...), func() {}, nil
}
