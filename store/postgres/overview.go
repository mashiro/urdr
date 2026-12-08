package postgres

import (
	"context"
	"database/sql"
	"time"

	"github.com/mashiro/urdr/store"
)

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
	// The latest limit events are those after from. Positions skip the
	// numbers that the processes reserved and did not use (Append), so
	// from is not head - limit.
	var head, from int64
	if err := s.db.QueryRowContext(ctx, `
		SELECT h.head, coalesce((SELECT min(position) FROM (SELECT position FROM urdr_events ORDER BY position DESC LIMIT $1) l), h.head + 1) - 1
		FROM (SELECT coalesce(max(position), 0) AS head FROM urdr_events) h`, max(limit, 0)).Scan(&head, &from); err != nil {
		return a, err
	}
	a.Head = uint64(head)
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
