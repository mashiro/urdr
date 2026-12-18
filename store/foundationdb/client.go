//go:build fdb

// Package foundationdb provides a sharded cluster client for FoundationDB.
package foundationdb

import (
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/fdbcell"
)

// Open binds domain to source, shards (1–256) and the set of stream types in the database identified by
// clusterFile. Pass the returned client to urdr.ConnectClient. Never run
// writable copies of a source in different databases.
func Open(clusterFile, domain, source string, shards int, streamTypes ...string) (urdr.ClusterClient, error) {
	g, err := fdbcell.Open(clusterFile, domain, source, shards, streamTypes...)
	if err != nil {
		return nil, err
	}
	return g.Client(), nil
}
