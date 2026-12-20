package backend

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres"
)

// Postgres configures a dedicated PostgreSQL pool.
type Postgres struct {
	URL     string
	Options []postgres.Option
}

// Open connects and pings with ctx. After a successful open, stop workers
// before closing the pool. Canceling ctx does not close an open pool.
func (p Postgres) Open(ctx context.Context, opts ...urdr.Option) (app *urdr.App, closeDB func(), err error) {
	db, err := postgres.Open(ctx, p.URL, p.Options...)
	if err != nil {
		return nil, nil, err
	}
	// Invalid App options panic before the caller can take ownership.
	defer func() {
		if app == nil {
			db.Close()
		}
	}()
	return urdr.New(db, opts...), db.Close, nil
}
