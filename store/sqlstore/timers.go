package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Schedule implements store.Store.
func (s *Store) Schedule(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(tx *sql.Tx) error { return s.schedule(ctx, tx, sc, "") })
}

// ChangeTimer implements store.Store. Changes are ordered as reactors read
// events, by their seqs; a position no event has, which only a test
// makes, orders by itself, before every event.
func (s *Store) ChangeTimer(ctx context.Context, tx *sql.Tx, c store.TimerChange) error {
	place, err := s.place(ctx, tx, c.Position)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	seq, position := place.Int64, int64(c.Position)
	// The timer's row, which this locks or inserts, makes concurrent
	// changes to the timer take turns.
	var lastSeq, lastPosition int64
	err = s.row(ctx, tx, `SELECT seq, position FROM urdr_timers WHERE timer = ? FOR UPDATE`, c.Timer).Scan(&lastSeq, &lastPosition)
	if errors.Is(err, sql.ErrNoRows) {
		var n int64
		if n, err = s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_timers (timer, seq, position) VALUES (?, ?, ?)`),
			c.Timer, seq, position); err != nil {
			return err
		}
		if n == 0 {
			// Another transaction inserted it meanwhile.
			err = s.row(ctx, tx, `SELECT seq, position FROM urdr_timers WHERE timer = ? FOR UPDATE`, c.Timer).Scan(&lastSeq, &lastPosition)
		} else {
			lastSeq, lastPosition = -1, -1
		}
	}
	if err != nil {
		return err
	}
	if lastSeq > seq || lastSeq == seq && lastPosition >= position {
		return nil
	}
	if lastSeq >= 0 {
		if _, err := s.exec(ctx, tx, `UPDATE urdr_timers SET seq = ?, position = ? WHERE timer = ?`, seq, position, c.Timer); err != nil {
			return err
		}
	}
	if _, err := s.exec(ctx, tx, `DELETE FROM urdr_schedule WHERE timer = ?`, c.Timer); err != nil {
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
	var under sql.NullString
	if timer != "" {
		under = sql.NullString{String: timer, Valid: true}
	}
	if _, err := s.exec(ctx, tx, s.d.InsertIgnore(`
		INSERT INTO urdr_schedule (command_key, command, data, due_at, trace_context, caused_by, correlation_id, actor, timer)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`), sc.Key, sc.Command, sc.Data, sc.Due.UnixMicro(), sc.TraceContext,
		int64(sc.Origin.CausedBy), sc.Origin.CorrelationID, sc.Origin.Actor, under); err != nil {
		return err
	}
	s.later(tx, coord.NoticeScheduled)
	return nil
}

// claim is how long Due keeps the commands it returns from other processes.
const claim = time.Minute

// next is when a scheduled command is due next.
const next = `coalesce(retry_at, due_at)`

// Due implements store.Store.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	var due []store.Scheduled
	wait := time.Duration(-1)
	// Checked first outside a transaction: the scheduler asks often, and
	// mostly nothing is due.
	var earliest sql.NullInt64
	if err := s.row(ctx, s.db, `SELECT min(`+next+`) - `+s.now()+` FROM urdr_schedule`).Scan(&earliest); err != nil {
		return nil, 0, err
	}
	if !earliest.Valid || earliest.Int64 > 0 {
		if earliest.Valid {
			wait = time.Duration(earliest.Int64) * time.Microsecond
		}
		return nil, wait, nil
	}
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		due = nil
		// Claimed for a while, so that another process does not run them
		// too; one left claimed by a process that stopped runs once the
		// claim runs out.
		rows, err := s.query(ctx, tx, `
			SELECT command_key FROM urdr_schedule WHERE `+next+` <= `+s.now()+`
			ORDER BY `+next+` LIMIT ? FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		var keys []any
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				_ = rows.Close()
				return err
			}
			keys = append(keys, key)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if len(keys) > 0 {
			in := `(` + placeholders(len(keys)) + `)`
			if _, err := s.exec(ctx, tx, `UPDATE urdr_schedule SET retry_at = `+s.now()+` + ? WHERE command_key IN `+in,
				append([]any{claim.Microseconds()}, keys...)...); err != nil {
				return err
			}
			rows, err := s.query(ctx, tx, `
				SELECT command_key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, retry_at
				FROM urdr_schedule WHERE command_key IN `+in, keys...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var sc store.Scheduled
				var at, claimed int64
				if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &at, &sc.TraceContext,
					&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &claimed); err != nil {
					_ = rows.Close()
					return err
				}
				sc.Due, sc.Claim = fromMicros(at), fromMicros(claimed)
				due = append(due, sc)
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return err
			}
			slices.SortFunc(due, func(a, b store.Scheduled) int { return a.Due.Compare(b.Due) })
		}
		// Measured by the database's clock, which due times are compared
		// with.
		var later sql.NullInt64
		if err := s.row(ctx, tx, `SELECT min(`+next+`) - `+s.now()+` FROM urdr_schedule WHERE `+next+` > `+s.now()).Scan(&later); err != nil {
			return err
		}
		if later.Valid {
			wait = time.Duration(max(later.Int64, 0)) * time.Microsecond
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return due, wait, nil
}

// PutOff implements store.Store. The delay doubles from a second up to an
// hour.
func (s *Store) PutOff(ctx context.Context, sc store.Scheduled) error {
	var attempts int
	err := s.row(ctx, s.db, `SELECT attempts FROM urdr_schedule WHERE command_key = ? AND retry_at = ?`, sc.Key, sc.Claim.UnixMicro()).Scan(&attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	delay := min(time.Second<<min(attempts, 12), time.Hour)
	_, err = s.exec(ctx, s.db, `UPDATE urdr_schedule SET attempts = attempts + 1, retry_at = `+s.now()+` + ? WHERE command_key = ? AND retry_at = ?`,
		delay.Microseconds(), sc.Key, sc.Claim.UnixMicro())
	return err
}

// Done implements store.Store.
func (s *Store) Done(ctx context.Context, sc store.Scheduled) error {
	_, err := s.exec(ctx, s.db, `DELETE FROM urdr_schedule WHERE command_key = ? AND retry_at = ?`, sc.Key, sc.Claim.UnixMicro())
	return err
}

// Unschedule implements store.Store.
func (s *Store) Unschedule(ctx context.Context, key string) error {
	_, err := s.exec(ctx, s.db, `DELETE FROM urdr_schedule WHERE command_key = ?`, key)
	return err
}

// Schedules implements store.Store.
func (s *Store) Schedules(ctx context.Context, f store.ScheduleFilter) ([]store.Scheduled, error) {
	q := `
		SELECT command_key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, ` + next + `, attempts
		FROM urdr_schedule WHERE 1 = 1`
	var args []any
	if f.Command != "" {
		q += ` AND command = ?`
		args = append(args, f.Command)
	}
	if f.After.Key != "" {
		after := f.After.Next.UnixMicro()
		q += ` AND (` + next + ` > ? OR ` + next + ` = ? AND command_key > ?)`
		args = append(args, after, after, f.After.Key)
	}
	if f.Reactor != "" {
		prefix := store.TimerPrefix(f.Reactor)
		q += ` AND substr(timer, 1, ?) = ?`
		args = append(args, utf8.RuneCountInString(prefix), prefix)
	}
	q += ` ORDER BY ` + next + `, command_key`
	if f.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, f.Limit)
	}
	rows, err := s.query(ctx, s.db, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []store.Scheduled
	for rows.Next() {
		var sc store.Scheduled
		var due, at int64
		if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &due, &sc.TraceContext,
			&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &at, &sc.Attempts); err != nil {
			return nil, err
		}
		sc.Due, sc.Next = fromMicros(due), fromMicros(at)
		out = append(out, sc)
	}
	return out, rows.Err()
}

// CancelScheduled implements store.Store.
func (s *Store) CancelScheduled(ctx context.Context, key, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		n, err := s.exec(ctx, tx, `DELETE FROM urdr_schedule WHERE command_key = ?`, key)
		if err != nil {
			return err
		}
		if n == 0 {
			return store.ErrNotScheduled
		}
		return s.recordDone(ctx, tx, store.RequestUnschedule, key, 0, actor)
	})
}

// Overdue implements store.Store.
func (s *Store) Overdue(ctx context.Context) (int, error) {
	var n int
	err := s.row(ctx, s.db, `SELECT count(*) FROM urdr_schedule WHERE due_at <= `+s.now()).Scan(&n)
	return n, err
}
