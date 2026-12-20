//go:build !fdb

package backend

import (
	"context"
	"errors"
	"fmt"

	"github.com/mashiro/urdr"
)

// Open returns an error wrapping errors.ErrUnsupported: this binary was
// built without the fdb tag.
func (f FoundationDB) Open(ctx context.Context, _ ...urdr.Option) (*urdr.App, error) {
	_, err := f.OpenCell(ctx)
	return nil, err
}

// OpenCell requires a build with the fdb tag.
func (f FoundationDB) OpenCell(context.Context) (urdr.Cell, error) {
	return nil, fmt.Errorf("backend: FoundationDB requires a binary built with -tags=fdb: %w", errors.ErrUnsupported)
}
