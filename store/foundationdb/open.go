package foundationdb

import (
	"context"
	"errors"
	"fmt"

	"github.com/mashiro/urdr"
)

// Auditor verifies every shard prefix from offset 0 and checks subscriber lanes.
type Auditor interface {
	Audit(ctx context.Context) error
}

// Audit runs a full log audit from offset 0 on a FoundationDB cluster client.
func Audit(ctx context.Context, client urdr.Cell) error {
	a, ok := client.(Auditor)
	if !ok {
		return errors.New("foundationdb: client does not support Audit")
	}
	return a.Audit(ctx)
}

// Open binds domain to source and shards (1–256) in the database identified by
// clusterFile. Pass the returned client to urdr.New. Never run
// writable copies of a source in different databases.
func Open(clusterFile, domain, source string, shards int) (urdr.Cell, error) {
	return OpenWithOptions(clusterFile, domain, source, shards)
}

// OpenWithOptions binds domain to source and shards (1–256) with
// optional client settings. Its errors begin with "foundationdb:" and name
// the domain; errors.Is and errors.As reach the underlying error.
func OpenWithOptions(clusterFile, domain, source string, shards int, opts ...Option) (urdr.Cell, error) {
	g, err := openGatewayWithOptions(clusterFile, domain, source, shards, opts...)
	if err != nil {
		return nil, fmt.Errorf("foundationdb: open domain %q: %w", domain, err)
	}
	return g.client(), nil
}
