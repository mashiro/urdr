package postgres

import (
	"context"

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

// DropTestClaims drops a page of claims like the end of a contract change.
func DropTestClaims(ctx context.Context, c urdr.Cell, namespace string) error {
	_, err := c.(*cell).emission.DropClaims(ctx, namespace)
	return err
}
