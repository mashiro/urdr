// Package postgres is urdr's PostgreSQL adapter. Open the database with the
// pgx driver (github.com/jackc/pgx/v5/stdlib): sql.Open("pgx", url).
package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr"
)

//go:embed schema.sql
var schema string

// channel is the LISTEN/NOTIFY channel announcing appended events and
// advanced projections.
const channel = "urdr"

// Store stores urdr's events in PostgreSQL.
type Store struct {
	db *sql.DB
}

var _ urdr.Store = (*Store)(nil)

// New returns a Store on the database.
func New(db *sql.DB) *Store {
	return &Store{db: db}
}

// Migrate implements urdr.Store.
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

// Load implements urdr.Store.
func (s *Store) Load(ctx context.Context, stream urdr.StreamRef, upTo uint64) ([]urdr.Record, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT version, position, recorded_at, data FROM urdr_events
		WHERE stream_type = $1 AND stream_id = $2 AND ($3 = 0 OR version <= $3)
		ORDER BY version`, stream.Type, stream.ID, int64(upTo))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []urdr.Record
	for rows.Next() {
		r := urdr.Record{Stream: stream}
		if err := rows.Scan(&r.Version, &r.Position, &r.RecordedAt, &r.Data); err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	return records, rows.Err()
}

// Append implements urdr.Store.
func (s *Store) Append(ctx context.Context, a urdr.Append, inline func(context.Context, *sql.Tx, []urdr.Record) error) ([]urdr.Record, error) {
	var records []urdr.Record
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
			r := urdr.Record{Stream: a.Stream, Version: a.Expected + uint64(i) + 1, Data: e.Data}
			err := tx.QueryRowContext(ctx, `
				INSERT INTO urdr_events (stream_type, stream_id, version, event, data)
				VALUES ($1, $2, $3, $4, $5) RETURNING position, recorded_at`,
				a.Stream.Type, a.Stream.ID, int64(r.Version), e.Case, e.Data).Scan(&r.Position, &r.RecordedAt)
			if isUniqueViolation(err, "urdr_events_stream_version") {
				return urdr.ErrVersionConflict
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
			if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, '')`, channel); err != nil {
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

// Reject implements urdr.Store.
func (s *Store) Reject(ctx context.Context, o urdr.Outcome, retention time.Duration) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		return reserve(ctx, tx, o, retention)
	})
}

// reserve records an outcome, replacing an expired one with the same key.
func reserve(ctx context.Context, tx *sql.Tx, o urdr.Outcome, retention time.Duration) error {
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
		return urdr.ErrDuplicateCommand
	}
	return err
}

// Outcome implements urdr.Store.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (urdr.Outcome, bool, error) {
	o := urdr.Outcome{Key: key}
	var code int32
	err := s.db.QueryRowContext(ctx, `
		SELECT stream_type, stream_id, command, version, position, code, message FROM urdr_commands
		WHERE key = $1 AND ($2 = 0 OR recorded_at >= now() - $2 * interval '1 microsecond')`,
		key, retention.Microseconds()).
		Scan(&o.Stream.Type, &o.Stream.ID, &o.Command, &o.Version, &o.Position, &code, &o.Message)
	if errors.Is(err, sql.ErrNoRows) {
		return urdr.Outcome{}, false, nil
	}
	if err != nil {
		return urdr.Outcome{}, false, err
	}
	o.Code = connect.Code(code)
	return o, true, nil
}

// IsUniqueViolation implements urdr.Store.
func (s *Store) IsUniqueViolation(err error) bool {
	return isUniqueViolation(err, "")
}

// isUniqueViolation reports whether err is a unique violation, of the named
// constraint unless it is empty.
func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && (constraint == "" || pgErr.ConstraintName == constraint)
}

// Advance implements urdr.Store.
//
// Events are read in (tx_id, position) order, and only from transactions
// older than every transaction still running: an event's transaction may
// commit after one with a later position, and reading by position alone
// would pass it over.
func (s *Store) Advance(ctx context.Context, projection string, limit int, apply func(context.Context, *sql.Tx, []urdr.Record) error) (int, bool, error) {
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
		rows, err := tx.QueryContext(ctx, `
			SELECT tx_id::text, position, stream_type, stream_id, version, recorded_at, data FROM urdr_events
			WHERE (tx_id, position) > ($1::xid8, $2) AND tx_id < pg_snapshot_xmin(pg_current_snapshot())
			ORDER BY tx_id, position
			LIMIT $3`, txID, position, limit)
		if err != nil {
			return err
		}
		var records []urdr.Record
		for rows.Next() {
			var r urdr.Record
			if err := rows.Scan(&txID, &r.Position, &r.Stream.Type, &r.Stream.ID, &r.Version, &r.RecordedAt, &r.Data); err != nil {
				_ = rows.Close()
				return err
			}
			records = append(records, r)
			// txID and position now mark the last event read.
			position = int64(r.Position)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		n = len(records)
		if n < limit {
			if err := tx.QueryRowContext(ctx, `
				SELECT EXISTS (SELECT FROM urdr_events
				WHERE (tx_id, position) > ($1::xid8, $2) AND tx_id >= pg_snapshot_xmin(pg_current_snapshot()))`,
				txID, position).Scan(&held); err != nil {
				return err
			}
		}
		if n == 0 {
			return nil
		}
		if err := apply(ctx, tx, records); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO urdr_projections (name, tx_id, position) VALUES ($1, $2::xid8, $3)
			ON CONFLICT (name) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position`,
			projection, txID, position); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `SELECT pg_notify($1, '')`, channel)
		return err
	})
	return n, held, err
}

// Reached implements urdr.Store.
func (s *Store) Reached(ctx context.Context, projection string, position uint64) (bool, error) {
	var reached sql.NullBool
	err := s.db.QueryRowContext(ctx, `
		SELECT (p.tx_id, p.position) >= (e.tx_id, e.position)
		FROM urdr_events e LEFT JOIN urdr_projections p ON p.name = $1
		WHERE e.position = $2`, projection, int64(position)).Scan(&reached)
	if errors.Is(err, sql.ErrNoRows) {
		return false, urdr.ErrUnknownPosition
	}
	return reached.Bool, err
}

// Listen implements urdr.Store.
func (s *Store) Listen(ctx context.Context, wake func()) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	var listenErr error
	_ = conn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*stdlib.Conn)
		if !ok {
			listenErr = fmt.Errorf("postgres: open the database with the pgx driver to listen for events, not %T", driverConn)
			return nil
		}
		if _, listenErr = c.Conn().Exec(ctx, "LISTEN "+channel); listenErr != nil {
			return driver.ErrBadConn
		}
		wake()
		for {
			if _, listenErr = c.Conn().WaitForNotification(ctx); listenErr != nil {
				// The connection is listening, or broken; either way it
				// must not go back to the pool.
				return driver.ErrBadConn
			}
			wake()
		}
	})
	return listenErr
}

// Purge implements urdr.Store.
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
