// Package postgres opens PostgreSQL URLs for run.
package postgres

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run/internal/dburl"
	"github.com/mashiro/urdr/store/postgres"
)

// Driver configures a dedicated PostgreSQL pool.
type Driver struct {
	// MaxConns overrides pgxpool's default unless the URL sets pool_max_conns.
	MaxConns int32
	Tracer   pgx.QueryTracer
	Options  []postgres.Option
}

func (d Driver) poolConfig(raw string) (*pgxpool.Config, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || !strings.HasPrefix(raw, u.Scheme+"://") {
		return nil, fmt.Errorf("%w: expected postgres://host/db or postgresql://host/db", dburl.ErrInvalid)
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil || u.Fragment != "" {
		return nil, fmt.Errorf("%w: malformed PostgreSQL query or unexpected fragment", dburl.ErrInvalid)
	}
	cfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, fmt.Errorf("%w: check PostgreSQL connection settings", dburl.ErrInvalid)
	}
	if d.MaxConns > 0 && !query.Has("pool_max_conns") {
		cfg.MaxConns = d.MaxConns
	}
	cfg.ConnConfig.Tracer = d.Tracer
	return cfg, nil
}

// Open opens a PostgreSQL Cell with the default driver settings.
func Open(ctx context.Context, raw string, types []string) (urdr.Cell, error) {
	return Driver{}.Open(ctx, raw, types)
}

// Open validates the URL before creating a dedicated pool owned by the Cell.
func (d Driver) Open(ctx context.Context, raw string, types []string) (cell urdr.Cell, err error) {
	cfg, err := d.poolConfig(raw)
	if err != nil {
		return nil, err
	}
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
}
