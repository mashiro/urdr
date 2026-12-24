package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store"
)

// TestDatabase exposes SQL primitives only to the adapter tests.
type TestDatabase = database

func NewTestDatabase(pool *pgxpool.Pool, opts ...Option) *TestDatabase {
	return newStore(pool, newOptions(opts))
}

func (s *database) TestPool() *pgxpool.Pool { return s.pool }
func (s *database) TestSource() string      { return s.bound.Load().source }

// DuplicateOutcome reads the outcome of a command after its append failed with
// duplicate.
func DuplicateOutcome(ctx context.Context, opened urdr.Cell, duplicate error, stream store.StreamRef, id string) (store.Outcome, error) {
	return opened.(*cell).duplicateOutcome(ctx, duplicate, decisionKey(stream, id, false), 0)
}
