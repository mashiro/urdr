package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
)

// TestDatabase exposes SQL primitives only to the adapter tests.
type TestDatabase = database

func NewTestDatabase(pool *pgxpool.Pool, opts ...Option) *TestDatabase {
	return newStore(pool, newOptions(opts))
}

func (s *database) TestPool() *pgxpool.Pool { return s.pool }
func (s *database) TestSource() string      { return *s.source.Load() }

const PurgeOutcomesSQL = purgeOutcomesSQL

// NewClockedCell opens a cell on pool whose process reads the time with now.
func NewClockedCell(ctx context.Context, pool *pgxpool.Pool, now func() time.Time) (urdr.Cell, error) {
	db := newStore(pool, newOptions(nil))
	db.now = now
	return bindCell(ctx, db)
}
