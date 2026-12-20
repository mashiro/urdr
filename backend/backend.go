// Package backend opens an App on a database selected at startup.
//
// Postgres and FoundationDB are configurations whose Open method returns
// an App that owns the storage it opened: App.Close stops the App and
// releases that storage. Both types exist in every build. FoundationDB.Open
// needs a binary built with the fdb tag and the native FoundationDB client;
// in other builds it returns an error wrapping errors.ErrUnsupported.
//
// Registration, Migrate, Check, Run and the command, state and observer
// APIs are the same on both. FoundationDB returns a connected App, which
// lacks the PostgreSQL-only features listed in docs/API.md ("Connected
// Apps"); registering one of them panics.
package backend

import (
	"context"

	"github.com/mashiro/urdr"
)

// Opener opens an App. On success the App owns what Open opened; close it
// with App.Close after use. On failure Open returns a nil App and releases
// what it opened.
type Opener interface {
	Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, error)
}
