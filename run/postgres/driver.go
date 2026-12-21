// Package postgres opens PostgreSQL URLs for run.
package postgres

import (
	"context"
	"errors"
	"net/url"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/store/postgres"
)

// Driver configures a dedicated PostgreSQL pool.
type Driver struct {
	// MaxConns overrides pgxpool's default unless the URL sets pool_max_conns.
	MaxConns int32
	Tracer   pgx.QueryTracer
	Options  []postgres.Option
}

// Schemes returns both PostgreSQL URL spellings.
func (Driver) Schemes() []string { return []string{"postgres", "postgresql"} }

func (d Driver) poolConfig(u *url.URL) (*pgxpool.Config, error) {
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil || u.Fragment != "" {
		return nil, errors.New("invalid PostgreSQL URL")
	}
	cfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, errors.New("invalid PostgreSQL connection settings")
	}
	if d.MaxConns > 0 && !query.Has("pool_max_conns") {
		cfg.MaxConns = d.MaxConns
	}
	cfg.ConnConfig.Tracer = d.Tracer
	return cfg, nil
}

// ParseURL validates pool settings before opening a connection.
func (d Driver) ParseURL(u *url.URL) (run.OpenCell, error) {
	cfg, err := d.poolConfig(u)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, types []string) (cell urdr.Cell, err error) {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			return nil, err
		}
		defer func() {
			if cell == nil {
				pool.Close()
			}
		}()
		return postgres.NewCell(ctx, pool, types, d.Options...)
	}, nil
}
