// Package backend opens an App using a database selected at startup.
// PostgreSQL is always available. FoundationDB requires the fdb build tag
// and the native FoundationDB client.
package backend

import (
	"context"

	"github.com/mashiro/urdr"
)

// OpenFunc is the signature of the Open method on a database configuration.
// On success, call the returned cleanup function after stopping workers.
// On failure, both the App and cleanup function are nil.
type OpenFunc func(context.Context, ...urdr.Option) (*urdr.App, func(), error)
