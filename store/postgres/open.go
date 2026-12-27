package postgres

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/dburl"
)

// Driver opens a PostgreSQL URL on a dedicated pool, as Open does, with the
// settings that are not in the URL. Its Open method is an urdr.OpenCell.
type Driver struct {
	// MaxConns limits the pool. pool_max_conns in the URL wins over it, and
	// without either (0 or less) pgxpool's default applies.
	MaxConns int32
	// Tracer instruments the queries, e.g. otelpgx.NewTracer(). Without one
	// they are not traced, even with urdr.Config.Telemetry.
	Tracer pgx.QueryTracer
	// Options are the store's, e.g. WithShards.
	Options []Option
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

// Open opens the Cell in the database a postgres:// or postgresql:// URL
// names, as Driver.Open does with no other settings, so queries are not
// traced (Driver.Tracer). It is an urdr.OpenCell.
func Open(ctx context.Context, raw string) (urdr.Cell, error) {
	return Driver{}.Open(ctx, raw)
}

// Open validates the URL before connecting. The Cell owns the pool, and the
// caller closes the Cell. Canceling ctx afterwards leaves the pool open. To
// use a pool of your own, call NewCell. It panics on an invalid option.
func (d Driver) Open(ctx context.Context, raw string) (cell urdr.Cell, err error) {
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
	return NewCell(ctx, pool, d.Options...)
}
