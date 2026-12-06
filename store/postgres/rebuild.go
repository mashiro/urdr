package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Reset implements store.Store.
func (s *Store) Reset(ctx context.Context, projection string, _ []string, reset func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		if err := reset(ctx, tx); err != nil {
			return err
		}
		for _, q := range []string{`DELETE FROM urdr_projections WHERE name = $1`, `DELETE FROM urdr_skipped WHERE name = $1`,
			`DELETE FROM urdr_failures WHERE name = $1`} {
			if _, err := tx.ExecContext(ctx, q, projection); err != nil {
				return err
			}
		}
		return s.later(ctx, tx, coord.NoticeEvents, coord.NoticeResumed)
	})
}

// ProjectionVersion implements store.Store.
func (s *Store) ProjectionVersion(ctx context.Context, tx *sql.Tx, projection string) (store.ProjectionVersion, bool, error) {
	var v store.ProjectionVersion
	err := tx.QueryRowContext(ctx, projectionVersionSQL, projection).Scan(&v.Version, &v.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ProjectionVersion{}, false, nil
	}
	return v, err == nil, err
}

// projectionVersionSQL reads the version of the tables of the projection
// named by $1.
const projectionVersionSQL = `SELECT version, digest FROM urdr_projection_versions WHERE name = $1`

// SetProjectionVersion implements store.Store.
func (s *Store) SetProjectionVersion(ctx context.Context, tx *sql.Tx, projection string, v store.ProjectionVersion) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_projection_versions (name, version, digest) VALUES ($1, $2, $3)
		ON CONFLICT (name) DO UPDATE SET version = excluded.version, digest = excluded.digest`,
		projection, v.Version, v.Digest)
	return err
}

// replayBatch is how many events Replay reads at a time.
const replayBatch = 1000

// Replay implements store.Store.
func (s *Store) Replay(ctx context.Context, projection string, types, _ []string, reset func(context.Context, *sql.Tx) error, apply func(context.Context, *sql.Tx, []store.Record) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// So that two processes replaying the projection take turns, and
		// the second sees what the first did.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		// Conflicts with appending, not with reading: commands wait until
		// the replay ends, and every event appended before it is committed
		// once the lock is taken.
		if _, err := tx.ExecContext(ctx, `LOCK TABLE urdr_events IN SHARE MODE`); err != nil {
			return err
		}
		if err := reset(ctx, tx); err != nil {
			return err
		}
		txID, position := "0", int64(0)
		for {
			rows, err := tx.QueryContext(ctx, `
				SELECT tx_id::text, `+recordColumns+` FROM urdr_events
				WHERE stream_type = ANY($1) AND (tx_id, position) > ($2::xid8, $3)
				ORDER BY urdr_events.tx_id, position LIMIT $4`, types, txID, position, replayBatch)
			if err != nil {
				return err
			}
			var records []store.Record
			sc := newRecordScanner(&txID)
			for rows.Next() {
				if err := sc.scan(rows); err != nil {
					_ = rows.Close()
					return err
				}
				records = append(records, sc.rec)
				position = int64(sc.rec.Position)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if len(records) == 0 {
				return nil
			}
			if err := apply(ctx, tx, records); err != nil {
				return err
			}
		}
	})
}
