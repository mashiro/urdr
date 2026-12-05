package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"slices"
	"time"

	"github.com/mashiro/urdr/store"
)

// Register implements store.Store.
func (s *Store) Register(ctx context.Context, entries []store.RegistryEntry) error {
	insert := s.d.Upsert(`
		INSERT INTO urdr_registry (kind, name, digest, data, version, first_seen_at, last_seen_at)
		VALUES (?, ?, ?, ?, ?, `+s.now()+`, `+s.now()+`)`, []string{"kind", "name", "digest"}, []string{"version", "last_seen_at"})
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, e := range entries {
			if _, err := s.exec(ctx, tx, insert, string(e.Kind), e.Name, e.Digest, e.Data, e.Version); err != nil {
				return err
			}
		}
		return nil
	})
}

// Registry implements store.Store.
func (s *Store) Registry(ctx context.Context) ([]store.RegistryEntry, error) {
	rows, err := s.query(ctx, s.db, `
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
		if err := s.row(ctx, s.db, `SELECT data FROM urdr_registry WHERE kind = ? AND name = ? AND digest = ?`,
			string(e.Kind), e.Name, e.Digest).Scan(&entries[i].Data); err != nil {
			return err
		}
	}
	return nil
}

// Activity implements store.Store. It counts in the process, since SQL's
// integer division is not the same everywhere.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var a store.Activity
	var head int64
	if err := s.row(ctx, s.db, `SELECT coalesce(max(position), 0) FROM urdr_events`).Scan(&head); err != nil {
		return a, err
	}
	a.Head = uint64(head)
	from, start := head-int64(limit), since.UnixMicro()
	// Partial when the event before the latest limit was stored since
	// the time too.
	var before sql.NullInt64
	if err := s.row(ctx, s.db, `SELECT max(recorded_at) FROM urdr_events WHERE position = (SELECT max(position) FROM urdr_events WHERE position <= ?)`,
		from).Scan(&before); err != nil {
		return a, err
	}
	a.Partial = before.Valid && before.Int64 >= start
	rows, err := s.query(ctx, s.db, `
		SELECT recorded_at, stream_type, event FROM urdr_events
		WHERE position > ? AND position <= ? AND recorded_at >= ?`, from, head, start)
	if err != nil {
		return a, err
	}
	defer func() { _ = rows.Close() }()
	counts := map[store.ActivityCount]int{}
	width := max(bucket.Microseconds(), 1)
	for rows.Next() {
		var at int64
		var c store.ActivityCount
		if err := rows.Scan(&at, &c.StreamType, &c.Event); err != nil {
			return a, err
		}
		c.Bucket = int((at - start) / width)
		counts[c]++
	}
	if err := rows.Err(); err != nil {
		return a, err
	}
	for c, n := range counts {
		c.Count = n
		a.Counts = append(a.Counts, c)
	}
	slices.SortFunc(a.Counts, func(x, y store.ActivityCount) int {
		return cmp.Or(cmp.Compare(x.Bucket, y.Bucket), cmp.Compare(x.StreamType, y.StreamType), cmp.Compare(x.Event, y.Event))
	})
	return a, nil
}
