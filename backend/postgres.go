package backend

import (
	"context"
	"slices"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/postgres"
)

// Postgres opens an App on a PostgreSQL pool of its own.
type Postgres struct {
	// ConnString is a pgx connection string: a URL or keyword/value
	// settings. Empty uses pgx's defaults and the PG* environment
	// variables. Its pool_max_conns sets the pool size (default the greater
	// of 4 and the number of CPUs); size it for the App's workers and
	// requests.
	ConnString string
	// Options configure the store, for example postgres.WithShards and
	// postgres.WithOutcomeRetention.
	Options []postgres.Option
}

// Open connects with ctx and pings. The App owns the pool: App.Close stops
// the App and then closes the pool, waiting for connections in use.
// Canceling ctx after Open returns does not close the pool. If store or App
// options panic, Open closes the pool before the panic continues.
func (p Postgres) Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, error) {
	db, err := postgres.Open(ctx, p.ConnString, p.Options...)
	if err != nil {
		return nil, err
	}
	var app *urdr.App
	defer func() {
		if app == nil {
			db.Close()
		}
	}()
	app = urdr.New(db, append(slices.Clip(opts), urdr.WithCloser(closer(db.Close)))...)
	return app, nil
}

// closer adapts a Close method without a result to io.Closer.
type closer func()

func (c closer) Close() error {
	c()
	return nil
}
