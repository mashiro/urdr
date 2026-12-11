package store

import (
	"context"
	"errors"
)

// ErrNoRows is returned by Row.Scan when a query returns no row.
var ErrNoRows = errors.New("urdr: no rows in result set")

// Row is a single row returned by Tx.QueryRow.
type Row interface {
	Scan(dest ...any) error
}

// Rows is a cursor of rows returned by Tx.Query.
type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close()
}

// Immediate is a Tx that keeps what Exec is given. Immediately sends what it
// kept, and from then on Exec sends each statement and returns its failure:
// for a caller that must tell the failure of its own statement from others'.
type Immediate interface {
	Immediately(ctx context.Context) error
}

// Writer takes the statements a reaction records together with its progress.
// It reads nothing: the statements, the progress and the commit may reach
// the database in one round trip, so Exec may report a statement's failure
// or leave it to the round that sends it.
type Writer interface {
	Exec(ctx context.Context, sql string, args ...any) error
}

// Tx is a database transaction passed to SQL projections, view handlers,
// and migration hooks. On store/postgres, postgres.Tx(tx) unwraps the
// underlying pgx.Tx for direct pgx.Batch or CopyFrom access.
//
// In a command's transaction, a background projection's round, a rebuild,
// a reset and a retry a store may keep what Exec is given and send it later,
// with the next read or with the commit: Exec then returns nil. A statement
// that fails fails the command when it is sent; a round, a rebuild, a reset
// and a retry are run again with each statement sent as it is executed. Such a Tx is an
// Immediate.
type Tx interface {
	Exec(ctx context.Context, sql string, args ...any) error
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) Row
}
