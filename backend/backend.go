// Package backend opens an App on a database selected at startup.
//
// Postgres and FoundationDB are configurations whose Open method returns
// an App that owns the storage it opened: App.Close stops the App and
// releases that storage. Both types exist in every build. FoundationDB.Open
// needs a binary built with the fdb tag and the native FoundationDB client;
// in other builds it returns an error wrapping errors.ErrUnsupported.
//
// FoundationDB returns a connected App, which has single-stream commands,
// state reads and observers but lacks reactions, timers, Unique,
// two-stream commands, AdminServer and other features docs/API.md lists
// under "Choosing a database at startup". Registering some of them panics;
// the others fail with FailedPrecondition.
package backend

import (
	"context"

	"github.com/mashiro/urdr"
)

// Opener opens an App. On success the App owns what Open opened; close it
// with App.Close after use. On failure Open returns a nil App and releases
// what it opened.
type Opener interface {
	// OpenCell returns a caller-owned storage endpoint. Close it after use.
	OpenCell(ctx context.Context) (urdr.Cell, error)
	Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, error)
}
