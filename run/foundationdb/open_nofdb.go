//go:build !fdb

package foundationdb

import (
	"context"
	"errors"
	"fmt"

	"github.com/mashiro/urdr"
)

func (Driver) open(context.Context, string, string, string, int, []string) (urdr.Cell, error) {
	return nil, fmt.Errorf("foundationdb: build with -tags=fdb and the native client: %w", errors.ErrUnsupported)
}
