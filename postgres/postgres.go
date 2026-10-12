// Package postgres is urdr's PostgreSQL adapter, on a pgx pool: it listens
// for notifications on a pgx connection, and gives projections and queries a
// database/sql view of the same pool.
package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"errors"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/store"
)

//go:embed schema.sql
var schema string

// channel is the LISTEN/NOTIFY channel; its payloads say what changed.
const (
	channel         = "urdr"
	payloadEvents   = "events"
	payloadSchedule = "schedule"
)

// Store stores urdr's events in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
	db   *sql.DB
}

var _ store.Store = (*Store)(nil)

// New returns a Store on the database.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, db: stdlib.OpenDBFromPool(pool)}
}

// DB is a database/sql view of the store's pool, for the application's
// queries and migrations.
func (s *Store) DB() *sql.DB {
	return s.db
}

// Migrate implements store.Store.
func (s *Store) Migrate(ctx context.Context) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Concurrent CREATE ... IF NOT EXISTS can still collide.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('urdr:migrate', 0))`); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, schema)
		return err
	})
}

// Load implements store.Store.
func (s *Store) Load(ctx context.Context, stream store.StreamRef, after, upTo uint64) ([]store.Record, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT version, position, recorded_at, data FROM urdr_events
		WHERE stream_type = $1 AND stream_id = $2 AND version > $3 AND ($4 = 0 OR version <= $4)
		ORDER BY version`, stream.Type, stream.ID, int64(after), int64(upTo))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	for rows.Next() {
		r := store.Record{Stream: stream}
		if err := rows.Scan(&r.Version, &r.Position, &r.RecordedAt, &r.Data); err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	return records, rows.Err()
}

// LoadSnapshot implements store.Store.
func (s *Store) LoadSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, error) {
	var snap store.Snapshot
	err := s.db.QueryRowContext(ctx, `
		SELECT version, data FROM urdr_snapshots
		WHERE stream_type = $1 AND stream_id = $2 AND state_version = $3 AND ($4 = 0 OR version <= $4)`,
		stream.Type, stream.ID, stateVersion, int64(upTo)).Scan(&snap.Version, &snap.Data)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Snapshot{}, false, nil
	}
	return snap, err == nil, err
}

// SaveSnapshot implements store.Store.
func (s *Store) SaveSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, snap store.Snapshot) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Locking the stream's subject keys makes a concurrent Forget wait,
		// then delete this snapshot with the others.
		if _, err := tx.ExecContext(ctx, `
			SELECT FROM urdr_subject_keys k JOIN urdr_subject_streams l ON l.subject = k.subject
			WHERE l.stream_type = $1 AND l.stream_id = $2 FOR SHARE OF k`, stream.Type, stream.ID); err != nil {
			return err
		}
		var forgotten bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT FROM urdr_subject_streams l
			WHERE l.stream_type = $1 AND l.stream_id = $2
			AND NOT EXISTS (SELECT FROM urdr_subject_keys k WHERE k.subject = l.subject))`,
			stream.Type, stream.ID).Scan(&forgotten); err != nil {
			return err
		}
		if forgotten {
			return nil
		}
		_, err := tx.ExecContext(ctx, `
			INSERT INTO urdr_snapshots (stream_type, stream_id, state_version, version, data)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (stream_type, stream_id, state_version) DO UPDATE
			SET version = excluded.version, data = excluded.data
			WHERE excluded.version > urdr_snapshots.version`,
			stream.Type, stream.ID, stateVersion, int64(snap.Version), snap.Data)
		return err
	})
}

// SubjectKeys implements store.Store.
func (s *Store) SubjectKeys(ctx context.Context, subjects []string, stream *store.StreamRef) (map[string][]byte, error) {
	keys := map[string][]byte{}
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if stream != nil {
			for _, subject := range subjects {
				key := make([]byte, 32)
				if _, err := rand.Read(key); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO urdr_subject_keys (subject, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
					subject, key); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO urdr_subject_streams (subject, stream_type, stream_id) VALUES ($1, $2, $3)
					ON CONFLICT DO NOTHING`, subject, stream.Type, stream.ID); err != nil {
					return err
				}
			}
		}
		rows, err := tx.QueryContext(ctx, `SELECT subject, key FROM urdr_subject_keys WHERE subject = ANY($1)`, subjects)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var subject string
			var key []byte
			if err := rows.Scan(&subject, &key); err != nil {
				return err
			}
			keys[subject] = key
		}
		return rows.Err()
	})
	return keys, err
}

// Forget implements store.Store.
func (s *Store) Forget(ctx context.Context, subject string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_subject_keys WHERE subject = $1`, subject); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `
			DELETE FROM urdr_snapshots s USING urdr_subject_streams l
			WHERE l.subject = $1 AND s.stream_type = l.stream_type AND s.stream_id = l.stream_id`, subject)
		return err
	})
}

// Append implements store.Store.
func (s *Store) Append(ctx context.Context, a store.Append, inline func(context.Context, *sql.Tx, []store.Record) error) ([]store.Record, error) {
	var records []store.Record
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		records = nil
		if a.Outcome != nil {
			// Reserved first: a concurrent repeat waits here for this
			// transaction, then finds the key taken.
			if err := reserve(ctx, tx, *a.Outcome, a.Retention); err != nil {
				return err
			}
		}
		for i, e := range a.Events {
			r := store.Record{Stream: a.Stream, Version: a.Expected + uint64(i) + 1, Data: e.Data}
			err := tx.QueryRowContext(ctx, `
				INSERT INTO urdr_events (stream_type, stream_id, version, event, data)
				VALUES ($1, $2, $3, $4, $5) RETURNING position, recorded_at`,
				a.Stream.Type, a.Stream.ID, int64(r.Version), e.Case, e.Data).Scan(&r.Position, &r.RecordedAt)
			if isUniqueViolation(err, "urdr_events_stream_version") {
				return store.ErrVersionConflict
			}
			if err != nil {
				return err
			}
			records = append(records, r)
		}
		if len(records) > 0 {
			if err := inline(ctx, tx, records); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadEvents); err != nil {
				return err
			}
		}
		if a.Outcome != nil {
			var position uint64
			if len(records) > 0 {
				position = records[len(records)-1].Position
			}
			_, err := tx.ExecContext(ctx, `UPDATE urdr_commands SET version = $2, position = $3 WHERE key = $1`,
				a.Outcome.Key, int64(a.Expected)+int64(len(records)), int64(position))
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// Reject implements store.Store.
func (s *Store) Reject(ctx context.Context, o store.Outcome, retention time.Duration) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		return reserve(ctx, tx, o, retention)
	})
}

// reserve records an outcome, replacing an expired one with the same key.
func reserve(ctx context.Context, tx *sql.Tx, o store.Outcome, retention time.Duration) error {
	if retention > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_commands WHERE key = $1 AND recorded_at < now() - $2 * interval '1 microsecond'`,
			o.Key, retention.Microseconds()); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_commands (key, stream_type, stream_id, command, version, position, code, message)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		o.Key, o.Stream.Type, o.Stream.ID, o.Command, int64(o.Version), int64(o.Position), int32(o.Code), o.Message)
	if isUniqueViolation(err, "urdr_commands_pkey") {
		return store.ErrDuplicateCommand
	}
	return err
}

// Outcome implements store.Store.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	o := store.Outcome{Key: key}
	var code int32
	err := s.db.QueryRowContext(ctx, `
		SELECT stream_type, stream_id, command, version, position, code, message FROM urdr_commands
		WHERE key = $1 AND ($2 = 0 OR recorded_at >= now() - $2 * interval '1 microsecond')`,
		key, retention.Microseconds()).
		Scan(&o.Stream.Type, &o.Stream.ID, &o.Command, &o.Version, &o.Position, &code, &o.Message)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Outcome{}, false, nil
	}
	if err != nil {
		return store.Outcome{}, false, err
	}
	o.Code = connect.Code(code)
	return o, true, nil
}

// IsUniqueViolation implements store.Store.
func (s *Store) IsUniqueViolation(err error) bool {
	return isUniqueViolation(err, "")
}

// isUniqueViolation reports whether err is a unique violation, of the named
// constraint unless it is empty.
func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && (constraint == "" || pgErr.ConstraintName == constraint)
}

// Advance implements store.Store.
//
// Events are read in (tx_id, position) order, and only from transactions
// older than every transaction still running: an event's transaction may
// commit after one with a later position, and reading by position alone
// would pass it over.
func (s *Store) Advance(ctx context.Context, projection string, limit int, apply func(context.Context, *sql.Tx, []store.Record) error) (int, bool, error) {
	var n int
	var held bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// An advisory lock rather than a row lock: a row lock would give
		// this transaction an id before it reads, and hold back the events
		// of transactions that started after it.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('urdr:projection:' || $1, 0))`, projection); err != nil {
			return err
		}
		txID, position := "0", int64(0)
		err := tx.QueryRowContext(ctx, `SELECT tx_id::text, position FROM urdr_projections WHERE name = $1`, projection).Scan(&txID, &position)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		records, lastTx, h, err := readAfter(ctx, tx, txID, position, limit)
		if err != nil {
			return err
		}
		held = h
		n = len(records)
		if n == 0 {
			return nil
		}
		if err := apply(ctx, tx, records); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO urdr_projections (name, tx_id, position) VALUES ($1, $2::xid8, $3)
			ON CONFLICT (name) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position`,
			projection, lastTx, int64(records[n-1].Position)); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadEvents)
		return err
	})
	return n, held, err
}

// querier is a *sql.DB or a *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// readAfter reads up to limit events after (txID, position) in (tx_id,
// position) order, only from transactions older than every running one: an
// event's transaction may commit after one with a later position, and
// reading by position alone would pass it over. It returns the events, the
// last one's transaction id, and whether committed events are held back by
// a running transaction.
func readAfter(ctx context.Context, q querier, txID string, position int64, limit int) ([]store.Record, string, bool, error) {
	// One horizon for both the read and the held check: a transaction in
	// another database ending between them would otherwise hide events from
	// both, and its end is not announced here.
	var horizon string
	if err := q.QueryRowContext(ctx, `SELECT pg_snapshot_xmin(pg_current_snapshot())::text`).Scan(&horizon); err != nil {
		return nil, "", false, err
	}
	rows, err := q.QueryContext(ctx, `
		SELECT tx_id::text, position, stream_type, stream_id, version, recorded_at, data FROM urdr_events
		WHERE (tx_id, position) > ($1::xid8, $2) AND tx_id < $3::xid8
		ORDER BY tx_id, position
		LIMIT $4`, txID, position, horizon, limit)
	if err != nil {
		return nil, "", false, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	for rows.Next() {
		var r store.Record
		if err := rows.Scan(&txID, &r.Position, &r.Stream.Type, &r.Stream.ID, &r.Version, &r.RecordedAt, &r.Data); err != nil {
			return nil, "", false, err
		}
		records = append(records, r)
		position = int64(r.Position)
	}
	if err := rows.Err(); err != nil {
		return nil, "", false, err
	}
	var held bool
	if len(records) < limit {
		if err := q.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT FROM urdr_events
			WHERE (tx_id, position) > ($1::xid8, $2) AND tx_id >= $3::xid8)`,
			txID, position, horizon).Scan(&held); err != nil {
			return nil, "", false, err
		}
	}
	return records, txID, held, nil
}

// ReadAfter implements store.Store.
func (s *Store) ReadAfter(ctx context.Context, position uint64, limit int) ([]store.Record, bool, error) {
	txID := "0"
	if position > 0 {
		err := s.db.QueryRowContext(ctx, `SELECT tx_id::text FROM urdr_events WHERE position = $1`, int64(position)).Scan(&txID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, store.ErrUnknownPosition
		}
		if err != nil {
			return nil, false, err
		}
	}
	records, _, held, err := readAfter(ctx, s.db, txID, int64(position), limit)
	return records, held, err
}

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, reactor string, position uint64, reason string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_skipped (name, position, error) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		reactor, int64(position), reason)
	return err
}

// Schedule implements store.Store.
func (s *Store) Schedule(ctx context.Context, tx *sql.Tx, sc store.Scheduled) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_schedule (key, command, data, due_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (key) DO NOTHING`, sc.Key, sc.Command, sc.Data, sc.Due); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadSchedule)
	return err
}

// Due implements store.Store.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	var due []store.Scheduled
	next := time.Duration(-1)
	// One transaction, so both queries compare with the same now(): a
	// command falling due between them would otherwise be in neither.
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			SELECT key, command, data, due_at FROM urdr_schedule WHERE due_at <= now()
			ORDER BY due_at LIMIT $1`, limit)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var sc store.Scheduled
			if err := rows.Scan(&sc.Key, &sc.Command, &sc.Data, &sc.Due); err != nil {
				return err
			}
			due = append(due, sc)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Measured by the database's clock, which due times are compared
		// with.
		var seconds sql.NullFloat64
		if err := tx.QueryRowContext(ctx, `
			SELECT extract(epoch FROM min(due_at) - now()) FROM urdr_schedule WHERE due_at > now()`).Scan(&seconds); err != nil {
			return err
		}
		if seconds.Valid {
			next = time.Duration(seconds.Float64 * float64(time.Second))
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return due, next, nil
}

// Unschedule implements store.Store.
func (s *Store) Unschedule(ctx context.Context, key string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
	return err
}

// Reached implements store.Store.
func (s *Store) Reached(ctx context.Context, projection string, position uint64) (bool, error) {
	var reached sql.NullBool
	err := s.db.QueryRowContext(ctx, `
		SELECT (p.tx_id, p.position) >= (e.tx_id, e.position)
		FROM urdr_events e LEFT JOIN urdr_projections p ON p.name = $1
		WHERE e.position = $2`, projection, int64(position)).Scan(&reached)
	if errors.Is(err, sql.ErrNoRows) {
		return false, store.ErrUnknownPosition
	}
	return reached.Bool, err
}

// Listen implements store.Store.
func (s *Store) Listen(ctx context.Context, notify func(store.Notice)) error {
	pooled, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// A listening connection must not go back to the pool.
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return err
	}
	notify(store.NoticeListening)
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		if n.Payload == payloadSchedule {
			notify(store.NoticeScheduled)
		} else {
			notify(store.NoticeEvents)
		}
	}
}

// Purge implements store.Store.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_commands WHERE recorded_at < now() - $1 * interval '1 microsecond'`,
		retention.Microseconds())
	return err
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
