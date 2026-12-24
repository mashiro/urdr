package postgres

import (
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestDatabase exposes SQL primitives only to the adapter tests.
type TestDatabase = database

// These name what the SQL primitives take and return.
type (
	Append                = appendRequest
	StreamAppend          = streamAppend
	Outcome               = outcome
	StreamVersion         = streamVersion
	DuplicateCommandError = duplicateCommandError
)

var (
	ErrVersionConflict  = errVersionConflict
	ErrDuplicateCommand = errDuplicateCommand
	ErrDeleted          = errDeleted
)

func NewTestDatabase(pool *pgxpool.Pool, opts ...Option) *TestDatabase {
	return newStore(pool, newOptions(opts))
}

func (s *database) TestPool() *pgxpool.Pool { return s.pool }
func (s *database) TestSource() string      { return *s.source.Load() }
