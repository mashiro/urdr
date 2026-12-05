package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Schedule implements store.Store.
func (s *Store) Schedule(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error { return s.schedule(ctx, tx, sc, "") })
}

// ChangeTimer implements store.Store.
func (s *Store) ChangeTimer(ctx context.Context, tx *sql.Tx, c store.TimerChange) error {
	res, err := s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_timers (timer, position) VALUES (?, ?)
		ON CONFLICT (timer) DO UPDATE SET position = excluded.position
		WHERE urdr_timers.position < excluded.position`,
		c.Timer, int64(c.Position))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE timer = ?`, c.Timer); err != nil {
		return err
	}
	if c.Schedule == nil {
		return nil
	}
	return s.schedule(ctx, tx, *c.Schedule, c.Timer)
}

// schedule records a command under the timer, or under none when timer is
// empty, and announces it.
func (s *Store) schedule(ctx context.Context, tx *sql.Tx, sc store.Scheduled, timer string) error {
	_, err := s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_schedule (key, command, data, due_at, trace_context, caused_by, correlation_id, actor, timer)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''))
		ON CONFLICT (key) DO NOTHING`, sc.Key, sc.Command, sc.Data, micros(sc.Due), sc.TraceContext,
		int64(sc.Origin.CausedBy), sc.Origin.CorrelationID, sc.Origin.Actor, timer)
	if err == nil {
		s.announce(ctx, coord.NoticeScheduled)
	}
	return err
}

// claim is how long Due keeps the commands it returns from another Due.
const claim = time.Minute

// Due implements store.Store.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	var due []store.Scheduled
	next := time.Duration(-1)
	// Checked first without the write lock, as in Advance.
	var earliest sql.NullInt64
	if err := s.reader(ctx).QueryRowContext(ctx, `SELECT min(coalesce(retry_at, due_at)) FROM urdr_schedule`).Scan(&earliest); err != nil {
		return nil, 0, err
	}
	if t := now(); !earliest.Valid || earliest.Int64 > t {
		if earliest.Valid {
			next = time.Duration(earliest.Int64-t) * time.Microsecond
		}
		return nil, next, nil
	}
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		t := now()
		rows, err := s.on(tx).QueryContext(ctx, `
			UPDATE urdr_schedule SET retry_at = ?
			WHERE key IN (SELECT key FROM urdr_schedule WHERE coalesce(retry_at, due_at) <= ? ORDER BY coalesce(retry_at, due_at)`+limitTo(limit)+`)
			RETURNING key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, retry_at`,
			t+claim.Microseconds(), t)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var sc store.Scheduled
			var at, claimed int64
			if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &at, &sc.TraceContext,
				&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &claimed); err != nil {
				return err
			}
			sc.Due, sc.Claim = fromMicros(at), fromMicros(claimed)
			due = append(due, sc)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		slices.SortFunc(due, func(a, b store.Scheduled) int { return a.Due.Compare(b.Due) })
		var earliest sql.NullInt64
		if err := s.on(tx).QueryRowContext(ctx, `SELECT min(coalesce(retry_at, due_at)) FROM urdr_schedule WHERE coalesce(retry_at, due_at) > ?`,
			t).Scan(&earliest); err != nil {
			return err
		}
		if earliest.Valid {
			next = time.Duration(earliest.Int64-t) * time.Microsecond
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
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = ?`, key)
		return err
	})
}

// Schedules implements store.Store.
func (s *Store) Schedules(ctx context.Context, f store.ScheduleFilter) ([]store.Scheduled, error) {
	limit := -1
	if f.Limit > 0 {
		limit = f.Limit
	}
	var after int64
	if !f.After.Next.IsZero() {
		after = f.After.Next.UnixMicro()
	}
	rows, err := s.reader(ctx).QueryContext(ctx, `
		SELECT key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, coalesce(retry_at, due_at), attempts
		FROM urdr_schedule
		WHERE (?1 = '' OR command = ?1) AND (?3 = '' OR (coalesce(retry_at, due_at), key) > (?2, ?3))
		AND (?5 = '' OR substr(timer, 1, length(?5)) = ?5)
		ORDER BY coalesce(retry_at, due_at), key LIMIT ?4`, f.Command, after, f.After.Key, limit, reactorTimers(f.Reactor))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []store.Scheduled
	for rows.Next() {
		var sc store.Scheduled
		var due, next int64
		if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &due, &sc.TraceContext,
			&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &next, &sc.Attempts); err != nil {
			return nil, err
		}
		sc.Due, sc.Next = fromMicros(due), fromMicros(next)
		out = append(out, sc)
	}
	return out, rows.Err()
}

// reactorTimers is what the names of the reactor's timers begin with, or
// empty for no reactor.
func reactorTimers(reactor string) string {
	if reactor == "" {
		return ""
	}
	return store.TimerPrefix(reactor)
}

// CancelScheduled implements store.Store.
func (s *Store) CancelScheduled(ctx context.Context, key, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = ?`, key)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotScheduled
		}
		return recordDone(ctx, s.on(tx), store.RequestUnschedule, key, 0, actor)
	})
}

// PutOff implements store.Store. The delay doubles from a second up to an
// hour.
func (s *Store) PutOff(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var attempts int
		if err := s.on(tx).QueryRowContext(ctx, `SELECT attempts FROM urdr_schedule WHERE key = ? AND retry_at = ?`,
			sc.Key, micros(sc.Claim)).Scan(&attempts); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		delay := min(time.Second<<min(attempts, 12), time.Hour)
		_, err := s.on(tx).ExecContext(ctx, `UPDATE urdr_schedule SET attempts = attempts + 1, retry_at = ? WHERE key = ?`,
			now()+delay.Microseconds(), sc.Key)
		return err
	})
}

// Done implements store.Store.
func (s *Store) Done(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = ? AND retry_at = ?`, sc.Key, micros(sc.Claim))
		return err
	})
}

// Overdue implements store.Store.
func (s *Store) Overdue(ctx context.Context) (int, error) {
	var n int
	err := s.reader(ctx).QueryRowContext(ctx, `SELECT count(*) FROM urdr_schedule WHERE due_at <= ?`, now()).Scan(&n)
	return n, err
}
