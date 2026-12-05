package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/mashiro/urdr/store"
)

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_skipped (name, position, error) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		name, int64(position), reason)
	return err
}

// Skipped implements store.Store.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT position, error, recorded_at FROM urdr_skipped WHERE name = $1 ORDER BY position`, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var skipped []store.Skipped
	for rows.Next() {
		var sk store.Skipped
		if err := rows.Scan(&sk.Position, &sk.Error, &sk.RecordedAt); err != nil {
			return nil, err
		}
		skipped = append(skipped, sk)
	}
	return skipped, rows.Err()
}

// failureColumns are the columns scanFailure reads, in its order.
const failureColumns = `name, position, error, stopped, since, updated_at`

func scanFailure(row interface{ Scan(...any) error }, f *store.Failure) error {
	return row.Scan(&f.Name, &f.Position, &f.Error, &f.Stopped, &f.Since, &f.UpdatedAt)
}

// ReportFailure implements store.Store. It takes the follower's lock, so
// that it sees the position of a process that passed the event meanwhile.
func (s *Store) ReportFailure(ctx context.Context, f store.Failure) (store.Failure, error) {
	var out store.Failure
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, f.Name); err != nil {
			return err
		}
		// Only for an event still ahead, and for a stop, the next one read:
		// below the horizon, so that no transaction still running can
		// commit an event before it.
		err := scanFailure(tx.QueryRowContext(ctx, `
			INSERT INTO urdr_failures (name, position, error, stopped)
			SELECT $1, $2::bigint, $3, $4
			FROM (SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			             coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position) p
			WHERE $2::bigint = 0 OR EXISTS (
				SELECT FROM urdr_events e WHERE e.position = $2::bigint AND (e.tx_id, e.position) > (p.tx_id, p.position)
				AND (NOT $4 OR e.tx_id < pg_snapshot_xmin(pg_current_snapshot()) AND NOT EXISTS (
					SELECT FROM urdr_events o
					WHERE (o.tx_id, o.position) > (p.tx_id, p.position) AND (o.tx_id, o.position) < (e.tx_id, e.position))))
			ON CONFLICT (name) DO UPDATE SET
				since = CASE WHEN urdr_failures.position = excluded.position THEN urdr_failures.since ELSE now() END,
				position = excluded.position, error = excluded.error, stopped = excluded.stopped, updated_at = now()
			WHERE excluded.stopped OR NOT urdr_failures.stopped
			RETURNING `+failureColumns, f.Name, int64(f.Position), f.Error, f.Stopped), &out)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	return out, err
}

// Failures implements store.Store.
func (s *Store) Failures(ctx context.Context) ([]store.Failure, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+failureColumns+` FROM urdr_failures ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var failures []store.Failure
	for rows.Next() {
		var f store.Failure
		if err := scanFailure(rows, &f); err != nil {
			return nil, err
		}
		failures = append(failures, f)
	}
	return failures, rows.Err()
}

// Resume implements store.Store.
func (s *Store) Resume(ctx context.Context, projection, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		var at int64
		err := tx.QueryRowContext(ctx, `DELETE FROM urdr_failures WHERE name = $1 AND stopped RETURNING position`, projection).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestResume, projection, uint64(at), actor); err != nil {
			return err
		}
		return s.later(ctx, tx, store.NoticeResumed)
	})
}

// Register implements store.Store.
func (s *Store) Register(ctx context.Context, entries []store.RegistryEntry) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, e := range entries {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO urdr_registry (kind, name, digest, data, version) VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (kind, name, digest) DO UPDATE SET version = excluded.version, last_seen_at = now()`,
				string(e.Kind), e.Name, e.Digest, e.Data, e.Version); err != nil {
				return err
			}
		}
		return nil
	})
}

// Registry implements store.Store.
func (s *Store) Registry(ctx context.Context) ([]store.RegistryEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT kind, name, digest, version, first_seen_at, last_seen_at
		FROM urdr_registry
		ORDER BY kind, name, first_seen_at, digest`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []store.RegistryEntry
	for rows.Next() {
		var e store.RegistryEntry
		if err := rows.Scan(&e.Kind, &e.Name, &e.Digest, &e.Version, &e.FirstSeenAt, &e.LastSeenAt); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// RegistryData implements store.Store.
func (s *Store) RegistryData(ctx context.Context, entries []store.RegistryEntry) error {
	for i, e := range entries {
		if err := s.db.QueryRowContext(ctx, `SELECT data FROM urdr_registry WHERE kind = $1 AND name = $2 AND digest = $3`,
			string(e.Kind), e.Name, e.Digest).Scan(&entries[i].Data); err != nil {
			return err
		}
	}
	return nil
}

// Activity implements store.Store.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var a store.Activity
	var head, from int64
	if err := s.db.QueryRowContext(ctx, `SELECT coalesce(max(position), 0) FROM urdr_events`).Scan(&head); err != nil {
		return a, err
	}
	a.Head, from = uint64(head), head-int64(limit)
	if err := s.db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT recorded_at >= $2 FROM urdr_events WHERE position <= $1 ORDER BY position DESC LIMIT 1), false)`,
		from, since).Scan(&a.Partial); err != nil {
		return a, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT (extract(epoch FROM recorded_at - $2) * 1000000)::bigint / $3, stream_type, event, count(*)
		FROM urdr_events WHERE position > $1 AND position <= $4 AND recorded_at >= $2
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, from, since, bucket.Microseconds(), head)
	if err != nil {
		return a, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var c store.ActivityCount
		if err := rows.Scan(&c.Bucket, &c.StreamType, &c.Event, &c.Count); err != nil {
			return a, err
		}
		a.Counts = append(a.Counts, c)
	}
	return a, rows.Err()
}
