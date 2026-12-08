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

// Activity implements store.Store. The latest events are the last in
// the order the log is read in, transaction id then position: a process
// takes its events' positions from blocks it reserved (Append), so a
// later event may have a smaller position than an earlier one.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var a store.Activity
	// The latest event, and the earliest of the latest limit events,
	// from which on they are counted.
	var head int64
	var fromTx sql.NullString
	var from sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `
		WITH latest AS (
			SELECT tx_id, position FROM urdr_events ORDER BY tx_id DESC, position DESC LIMIT $1)
		SELECT
			coalesce((SELECT position FROM urdr_events ORDER BY tx_id DESC, position DESC LIMIT 1), 0),
			(SELECT tx_id::text FROM latest ORDER BY tx_id, position LIMIT 1),
			(SELECT position FROM latest ORDER BY tx_id, position LIMIT 1)`, max(limit, 0)).Scan(&head, &fromTx, &from); err != nil {
		return a, err
	}
	a.Head = uint64(head)
	if !from.Valid {
		// No event counted: whether the latest was stored since.
		err := s.db.QueryRowContext(ctx, `
			SELECT coalesce((SELECT recorded_at >= $1 FROM urdr_events ORDER BY tx_id DESC, position DESC LIMIT 1), false)`,
			since).Scan(&a.Partial)
		return a, err
	}
	if err := s.db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT recorded_at >= $3 FROM urdr_events WHERE (tx_id, position) < ($1::xid8, $2)
			ORDER BY tx_id DESC, position DESC LIMIT 1), false)`,
		fromTx.String, from.Int64, since).Scan(&a.Partial); err != nil {
		return a, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT (extract(epoch FROM recorded_at - $2) * 1000000)::bigint / $3, stream_type, event, count(*)
		FROM urdr_events WHERE (tx_id, position) >= ($1::xid8, $4) AND recorded_at >= $2
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, fromTx.String, since, bucket.Microseconds(), from.Int64)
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
