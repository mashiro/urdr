package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Reset implements store.Store.
func (s *Store) Reset(ctx context.Context, projection string, _ []string, reset func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := reset(ctx, tx); err != nil {
			return err
		}
		for _, q := range []string{`DELETE FROM urdr_projections WHERE name = ?`, `DELETE FROM urdr_skipped WHERE name = ?`,
			`DELETE FROM urdr_failures WHERE name = ?`} {
			if _, err := s.on(tx).ExecContext(ctx, q, projection); err != nil {
				return err
			}
		}
		s.announce(ctx, coord.NoticeEvents)
		s.announce(ctx, coord.NoticeResumed)
		return nil
	})
}

// replayBatch is how many events Replay reads at a time.
const replayBatch = 1000

// ProjectionVersion implements store.Store.
func (s *Store) ProjectionVersion(ctx context.Context, tx *sql.Tx, projection string) (store.ProjectionVersion, bool, error) {
	var v store.ProjectionVersion
	err := s.on(tx).QueryRowContext(ctx, `SELECT version, digest FROM urdr_projection_versions WHERE name = ?1`, projection).Scan(&v.Version, &v.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ProjectionVersion{}, false, nil
	}
	return v, err == nil, err
}

// SetProjectionVersion implements store.Store.
func (s *Store) SetProjectionVersion(ctx context.Context, tx *sql.Tx, projection string, v store.ProjectionVersion) error {
	_, err := s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_projection_versions (name, version, digest) VALUES (?1, ?2, ?3)
		ON CONFLICT (name) DO UPDATE SET version = excluded.version, digest = excluded.digest`,
		projection, v.Version, v.Digest)
	return err
}

// Replay implements store.Store. Its transaction is a write transaction, so
// appends wait for it.
func (s *Store) Replay(ctx context.Context, _ string, types, _ []string, reset func(context.Context, *sql.Tx) error, apply func(context.Context, *sql.Tx, []store.Record) error) error {
	typeList, err := json.Marshal(types)
	if err != nil {
		return err
	}
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := reset(ctx, tx); err != nil {
			return err
		}
		var position uint64
		for {
			records, err := queryRecords(ctx, s.on(tx), 0, `
				SELECT `+recordColumns+` FROM urdr_events
				WHERE stream_type IN (SELECT value FROM json_each(?)) AND position > ?
				ORDER BY position`+limitTo(replayBatch), string(typeList), int64(position))
			if err != nil {
				return err
			}
			if len(records) == 0 {
				return nil
			}
			if err := apply(ctx, tx, records); err != nil {
				return err
			}
			position = records[len(records)-1].Position
		}
	})
}
