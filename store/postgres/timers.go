package postgres

import (
	"context"
	"database/sql"
	"slices"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Schedule implements store.Store.
func (s *Store) Schedule(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(tx *sql.Tx) error { return s.schedule(ctx, tx, sc, "") })
}

// ChangeTimer implements store.Store.
func (s *Store) ChangeTimer(ctx context.Context, tx *sql.Tx, c store.TimerChange) error {
	// The row lock the upsert takes makes concurrent changes to the timer
	// take turns. Changes are ordered as reactors read events, by their
	// transaction ids first: an event's position does not say which of two
	// transactions committed first. (A position no event has, which only a
	// test makes, orders by itself.)
	res, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_timers (timer, tx_id, position)
		VALUES ($1, coalesce(
			(SELECT tx_id FROM urdr_events WHERE position = $2),
			(SELECT tx_id FROM urdr_gone WHERE position = $2), '0'), $2)
		ON CONFLICT (timer) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position
		WHERE (urdr_timers.tx_id, urdr_timers.position) < (excluded.tx_id, excluded.position)`,
		c.Timer, int64(c.Position))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE timer = $1`, c.Timer); err != nil {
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
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_schedule (key, command, data, due_at, trace_context, caused_by, correlation_id, actor, timer)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, ''))
		ON CONFLICT (key) DO NOTHING`, sc.Key, sc.Command, sc.Data, sc.Due, sc.TraceContext,
		int64(sc.Origin.CausedBy), sc.Origin.CorrelationID, sc.Origin.Actor, timer); err != nil {
		return err
	}
	return s.later(ctx, tx, coord.NoticeScheduled)
}

// claim is how long Due keeps the commands it returns from other processes.
const claim = time.Minute

// Due implements store.Store.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	var due []store.Scheduled
	next := time.Duration(-1)
	// One transaction, so both queries compare with the same now(): a
	// command falling due between them would otherwise be in neither.
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// Claimed for a while, so that another process does not run them
		// too; one left claimed by a process that stopped runs once the
		// claim runs out.
		rows, err := tx.QueryContext(ctx, `
			WITH due AS (
				SELECT key FROM urdr_schedule WHERE coalesce(retry_at, due_at) <= now()
				ORDER BY coalesce(retry_at, due_at) LIMIT $1 FOR UPDATE SKIP LOCKED
			)
			UPDATE urdr_schedule s SET retry_at = now() + $2 * interval '1 microsecond'
			FROM due WHERE s.key = due.key
			RETURNING s.key, coalesce(s.timer, ''), s.command, s.data, s.due_at, s.trace_context, s.caused_by, s.correlation_id, s.actor, s.retry_at`,
			limit, claim.Microseconds())
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var sc store.Scheduled
			if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &sc.Due, &sc.TraceContext,
				&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &sc.Claim); err != nil {
				return err
			}
			due = append(due, sc)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		slices.SortFunc(due, func(a, b store.Scheduled) int { return a.Due.Compare(b.Due) })
		// Measured by the database's clock, which due times are compared
		// with.
		var seconds sql.NullFloat64
		if err := tx.QueryRowContext(ctx, `
			SELECT extract(epoch FROM min(coalesce(retry_at, due_at)) - now()) FROM urdr_schedule
			WHERE coalesce(retry_at, due_at) > now()`).Scan(&seconds); err != nil {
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

// PutOff implements store.Store. The delay doubles from a second up to an
// hour.
func (s *Store) PutOff(ctx context.Context, sc store.Scheduled) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE urdr_schedule SET attempts = attempts + 1,
		retry_at = now() + least(interval '1 second' * power(2, least(attempts, 12)), interval '1 hour')
		WHERE key = $1 AND retry_at = $2`, sc.Key, sc.Claim)
	return err
}

// Done implements store.Store.
func (s *Store) Done(ctx context.Context, sc store.Scheduled) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1 AND retry_at = $2`, sc.Key, sc.Claim)
	return err
}

// Unschedule implements store.Store.
func (s *Store) Unschedule(ctx context.Context, key string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
	return err
}

// Schedules implements store.Store.
func (s *Store) Schedules(ctx context.Context, f store.ScheduleFilter) ([]store.Scheduled, error) {
	limit := sql.NullInt64{Int64: int64(f.Limit), Valid: f.Limit > 0}
	rows, err := s.db.QueryContext(ctx, `
		SELECT key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, coalesce(retry_at, due_at), attempts
		FROM urdr_schedule
		WHERE ($1 = '' OR command = $1) AND ($3 = '' OR (coalesce(retry_at, due_at), key) > ($2::timestamptz, $3))
		AND ($5 = '' OR starts_with(timer, $5))
		ORDER BY coalesce(retry_at, due_at), key LIMIT $4`, f.Command, f.After.Next, f.After.Key, limit, reactorTimers(f.Reactor))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []store.Scheduled
	for rows.Next() {
		var sc store.Scheduled
		if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &sc.Due, &sc.TraceContext,
			&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &sc.Next, &sc.Attempts); err != nil {
			return nil, err
		}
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotScheduled
		}
		return recordDone(ctx, tx, store.RequestUnschedule, key, 0, actor)
	})
}

// Overdue implements store.Store.
func (s *Store) Overdue(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM urdr_schedule WHERE due_at <= now()`).Scan(&n)
	return n, err
}
