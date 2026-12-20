// Package backend shows how an application can select its database at startup.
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

// Open returns an App and a function to close its pool after workers stop.
func (p Postgres) Open(ctx context.Context, opts ...urdr.Option) (*urdr.App, func(), error) {
	db, err := postgres.Open(ctx, p.URL, p.Options...)
	if err != nil {
		return nil, nil, err
	}
	return urdr.New(db, opts...), db.Close, nil
}
