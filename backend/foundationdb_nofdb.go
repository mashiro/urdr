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
func (f FoundationDB) Open(context.Context, ...urdr.Option) (*urdr.App, error) {
	return nil, fmt.Errorf("backend: FoundationDB requires a binary built with -tags=fdb: %w", errors.ErrUnsupported)
}
