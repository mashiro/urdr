//go:build fdb

// Package foundationdb provides a fixed, two-shard cluster client for FoundationDB.
package foundationdb

import (
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/fdbcell"
)

// Open binds domain to source and streamType in the database identified by
// clusterFile. Pass the returned client to urdr.ConnectClient. Never run
// writable copies of a source in different databases.
func Open(clusterFile, domain, source, streamType string) (urdr.ClusterClient, error) {
	g, err := fdbcell.OpenStream(clusterFile, domain, source, streamType)
	if err != nil {
		return nil, err
	}
	return g.Client(), nil
}
