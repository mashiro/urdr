//go:build fdb

package foundationdb

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/foundationdb"
)

func (d Driver) open(ctx context.Context, file, domain, source string, shards int, types []string) (urdr.Cell, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return foundationdb.OpenWithOptions(file, domain, source, shards, types, d.Options...)
}
