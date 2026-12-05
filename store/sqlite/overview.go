package sqlite

import (
	"context"
	"database/sql"
	"time"

	"github.com/mashiro/urdr/store"
)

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
