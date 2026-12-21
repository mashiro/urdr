package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// migrateStreamOrder builds the replacement primary key outside the schema
// transaction so writes can continue during both scans of urdr_streams.
func (s *database) migrateStreamOrder(ctx context.Context) error {
	pooled, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// The session lock must span transactions. Close this connection even
	// on cancellation so a pooled connection never retains the lock.
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()

	// A blocking lock call would hold a snapshot that CREATE INDEX
	// CONCURRENTLY can itself be waiting for.
	for {
		var locked bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(1970431090, 16)").Scan(&locked); err != nil {
			return err
		}
		if locked {
			break
		}
		if !sleepJitter(ctx, 100*time.Millisecond) {
			return ctx.Err()
		}
	}

	// Another opener may already have swapped the key. An interrupted
	// build can leave an invalid index, or a valid one ready to attach.
	var needed, invalid bool
	err = conn.QueryRow(ctx, `
		SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass('urdr_streams')
			AND attname = 'stream_id' AND attcollation <> '"C"'::regcollation),
			EXISTS (SELECT FROM pg_index WHERE indrelid = to_regclass('urdr_streams')
				AND indexrelid = to_regclass('urdr_streams_byte_order') AND NOT indisvalid)`).Scan(&needed, &invalid)
	if err != nil || !needed {
		return err
	}
	if invalid {
		if _, err := conn.Exec(ctx, "DROP INDEX CONCURRENTLY urdr_streams_byte_order"); err != nil {
			return err
		}
	}
	if _, err := conn.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS urdr_streams_byte_order
		ON urdr_streams (stream_type, stream_id COLLATE "C")`); err != nil {
		return err
	}

	// One implicit transaction. Drop the old key first so changing the
	// collation reuses the matching index without rebuilding the old one.
	// Let short overlapping transactions drain, but don't stall writers
	// behind a long-running reader while waiting for the exclusive lock.
	for {
		_, err := conn.Exec(ctx, `
			SET LOCAL lock_timeout = '10ms';
			LOCK TABLE urdr_streams IN ACCESS EXCLUSIVE MODE;
			ALTER TABLE urdr_streams DROP CONSTRAINT urdr_streams_pkey;
			ALTER TABLE urdr_streams ALTER COLUMN stream_id TYPE text COLLATE "C";
			ALTER TABLE urdr_streams ADD CONSTRAINT urdr_streams_pkey
				PRIMARY KEY USING INDEX urdr_streams_byte_order`)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "55P03" {
			return err
		}
		if !sleepJitter(ctx, 100*time.Millisecond) {
			return ctx.Err()
		}
	}
}
