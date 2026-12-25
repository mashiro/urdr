// Package postgres keeps the receipts of urdr.ApplyOnce, and the evidence of
// tracked Views (Views), in the PostgreSQL database of a read model that is
// written through pgx. The database urdr stores its events in does not matter.
//
//	import pgreceipts "github.com/mashiro/urdr/receipts/postgres"
//
//	receipts := pgreceipts.New(pool, "sku_receipts")
//	urdr.ObserveBatch(totals, carts, urdr.ApplyOnce(receipts, addToSkus))
//
// It is short enough to copy for another driver or database.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
)

const maxAttempts = 5

// receipts is a table with the positions of the events a read model has taken.
type receipts struct {
	pool *pgxpool.Pool
	take string
}

// New returns the receipts in table, which may name its schema as in
// "reports.sku_receipts". Give each read model a table of its own, in the
// database of the model, and create it along with the model's tables:
//
//	CREATE TABLE sku_receipts (position text COLLATE "C" PRIMARY KEY)
//
// A transaction that PostgreSQL ends because of a deadlock or a conflict runs
// again, up to five times in all. The table's name is matched as PostgreSQL
// stores it, in lower case unless the statement quoted it.
func New(pool *pgxpool.Pool, table string) urdr.Receipts[pgx.Tx] {
	if pool == nil {
		panic("postgres: nil pool")
	}
	name := strings.Split(table, ".")
	if slices.Contains(name, "") {
		panic(fmt.Sprintf("postgres: %q does not name a table", table))
	}
	return &receipts{pool: pool, take: fmt.Sprintf(
		`INSERT INTO %s (position) SELECT unnest($1::text[]) ON CONFLICT (position) DO NOTHING RETURNING position`,
		pgx.Identifier(name).Sanitize())}
}

// Transact runs fn in a transaction, and again when PostgreSQL ends it because
// of a deadlock or a conflict with another one.
func (r *receipts) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	return transact(ctx, r.pool, fn)
}

func transact(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	for attempt := 1; ; attempt++ {
		// Those who record a position need to see the transactions they waited for.
		err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, fn)
		if err == nil || attempt == maxAttempts || !conflict(err) {
			return err
		}
		// Let the other transaction go on first.
		select {
		case <-ctx.Done():
			return err
		case <-time.After(rand.N(10 * time.Millisecond << attempt)):
		}
	}
}

func conflict(err error) bool {
	pg, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (pg.Code == "40001" || pg.Code == "40P01")
}

// Take records the positions and returns the new ones. It waits for another
// transaction that has taken one of them and has not ended.
func (r *receipts) Take(ctx context.Context, tx pgx.Tx, positions []string) ([]string, error) {
	rows, err := tx.Query(ctx, r.take, positions)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
