package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/mashiro/urdr/store"
)

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error {
	_, err := s.on(tx).ExecContext(ctx, `INSERT INTO urdr_skipped (name, position, error, recorded_at) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		name, int64(position), reason, now())
	return err
}

// Skipped implements store.Store.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `SELECT position, error, recorded_at FROM urdr_skipped WHERE name = ? ORDER BY position`, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var skipped []store.Skipped
	for rows.Next() {
		var sk store.Skipped
		var at int64
		if err := rows.Scan(&sk.Position, &sk.Error, &at); err != nil {
			return nil, err
		}
		sk.RecordedAt = fromMicros(at)
		skipped = append(skipped, sk)
	}
	return skipped, rows.Err()
}

// failureColumns are the columns scanFailure reads, in its order.
const failureColumns = `name, position, error, stopped, since, updated_at`

func scanFailure(row interface{ Scan(...any) error }, f *store.Failure) error {
	var since, updated int64
	err := row.Scan(&f.Name, &f.Position, &f.Error, &f.Stopped, &since, &updated)
	f.Since, f.UpdatedAt = fromMicros(since), fromMicros(updated)
	return err
}

// ReportFailure implements store.Store.
func (s *Store) ReportFailure(ctx context.Context, f store.Failure) (store.Failure, error) {
	var out store.Failure
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		// Only for an event still ahead, and for a stop, the next one read:
		// another process may have passed it, or reset the projection,
		// since this one failed on it.
		at := now()
		err := scanFailure(s.on(tx).QueryRowContext(ctx, `
			INSERT INTO urdr_failures (name, position, error, stopped, since, updated_at)
			SELECT ?1, ?2, ?3, ?4, ?5, ?5
			FROM (SELECT coalesce((SELECT position FROM urdr_projections WHERE name = ?1), 0) AS position) p
			WHERE ?2 = 0 OR ?2 > p.position AND EXISTS (SELECT 1 FROM urdr_events WHERE position = ?2)
				AND (NOT ?4 OR NOT EXISTS (SELECT 1 FROM urdr_events WHERE position > p.position AND position < ?2))
			ON CONFLICT (name) DO UPDATE SET
				since = CASE WHEN urdr_failures.position = excluded.position THEN urdr_failures.since ELSE excluded.since END,
				position = excluded.position, error = excluded.error, stopped = excluded.stopped, updated_at = excluded.updated_at
			WHERE excluded.stopped OR NOT urdr_failures.stopped
			RETURNING `+failureColumns, f.Name, int64(f.Position), f.Error, f.Stopped, at), &out)
		if errors.Is(err, sql.ErrNoRows) {
			out = store.Failure{}
			return nil
		}
		return err
	})
	return out, err
}

// Failures implements store.Store.
func (s *Store) Failures(ctx context.Context) ([]store.Failure, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `SELECT `+failureColumns+` FROM urdr_failures ORDER BY name`)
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
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var at int64
		err := s.on(tx).QueryRowContext(ctx, `DELETE FROM urdr_failures WHERE name = ? AND stopped RETURNING position`, projection).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestResume, projection, uint64(at), actor); err != nil {
			return err
		}
		s.announce(ctx, store.NoticeResumed)
		return nil
	})
}

// Register implements store.Store.
func (s *Store) Register(ctx context.Context, entries []store.RegistryEntry) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		at := now()
		for _, e := range entries {
			if _, err := s.on(tx).ExecContext(ctx, `
				INSERT INTO urdr_registry (kind, name, digest, data, version, first_seen_at, last_seen_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
				ON CONFLICT (kind, name, digest) DO UPDATE SET version = excluded.version, last_seen_at = excluded.last_seen_at`,
				string(e.Kind), e.Name, e.Digest, e.Data, e.Version, at); err != nil {
				return err
			}
		}
		return nil
	})
}

// Registry implements store.Store.
func (s *Store) Registry(ctx context.Context) ([]store.RegistryEntry, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `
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
		var first, last int64
		if err := rows.Scan(&e.Kind, &e.Name, &e.Digest, &e.Version, &first, &last); err != nil {
			return nil, err
		}
		e.FirstSeenAt, e.LastSeenAt = fromMicros(first), fromMicros(last)
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// RegistryData implements store.Store.
func (s *Store) RegistryData(ctx context.Context, entries []store.RegistryEntry) error {
	for i, e := range entries {
		if err := s.reader(ctx).QueryRowContext(ctx, `SELECT data FROM urdr_registry WHERE kind = ?1 AND name = ?2 AND digest = ?3`,
			string(e.Kind), e.Name, e.Digest).Scan(&entries[i].Data); err != nil {
			return err
		}
	}
	return nil
}

// Activity implements store.Store.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var a store.Activity
	db := s.reader(ctx)
	var head int64
	if err := db.QueryRowContext(ctx, `SELECT coalesce(max(position), 0) FROM urdr_events`).Scan(&head); err != nil {
		return a, err
	}
	a.Head = uint64(head)
	from := head - int64(limit)
	if err := db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT recorded_at >= ? FROM urdr_events WHERE position <= ? ORDER BY position DESC LIMIT 1), 0)`,
		micros(since), from).Scan(&a.Partial); err != nil {
		return a, err
	}
	rows, err := db.QueryContext(ctx, `
		SELECT (recorded_at - ?) / ?, stream_type, event, count(*)
		FROM urdr_events WHERE position > ? AND position <= ? AND recorded_at >= ?
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, micros(since), bucket.Microseconds(), from, head, micros(since))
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
