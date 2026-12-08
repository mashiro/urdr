package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// errMoved is a reactor's position having moved since its events were
// read: another process reacted to them.
var errMoved = errors.New("sqlite: another process moved the position")

// Advance implements store.Store. Positions are in commit order, so reading
// after the projection's position never passes over an event, and none is
// ever held back.
func (s *Store) Advance(ctx context.Context, projection string, limit int, versioned bool, apply store.AdvanceFunc) (n int, held bool, err error) {
	// Checked first without the write lock: wakeups with nothing to read
	// are common (every poll after a write), and the lock is the
	// database's only one.
	if behind, err := s.behind(ctx, projection); err != nil || !behind {
		return 0, false, err
	}
	// From here on there are events to read: the round has a span.
	ctx, round := tracing.Advance(ctx, s.tracer, tracing.KindProjection, projection, time.Time{})
	defer func() { round.End(err) }()
	err = s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		position, err := projectionPosition(ctx, s.on(tx), projection)
		if err != nil {
			return err
		}
		records, err := queryRecords(ctx, s.on(tx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position > ? ORDER BY position`+limitTo(limit),
			position)
		if err != nil {
			return err
		}
		n = len(records)
		round.Read(records, false)
		if n == 0 {
			return nil
		}
		var version *store.ProjectionVersion
		if versioned {
			v, ok, err := s.ProjectionVersion(ctx, tx, projection)
			if err != nil {
				return err
			}
			if ok {
				version = &v
			}
		}
		stmts, err := apply(ctx, tx, records, version)
		if err != nil {
			return err
		}
		round.Statements(len(stmts))
		if err := store.Exec(ctx, tx, stmts); err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeAdvanced)
		return s.setPosition(ctx, tx, projection, records[n-1].Position)
	})
	return n, false, err
}

// React implements store.Store. The events are read, and react runs,
// outside any transaction, so that a long reaction does not hold the one
// write lock. It is exclusive within the process; another process on the
// same file (not the intended use) may react to the same events, and then
// only the first to finish moves the position, since it moves only from
// where it was read, and the other's write is rolled back.
//
// Whether the reactor is paused is read with its position: before the
// events are read, and in each transaction that records a position, after
// which react is passed no more events.
func (s *Store) React(ctx context.Context, reactor, partition string, limit int, react store.ReactFunc) (read, done int, held, paused bool, err error) {
	unlock, err := s.lock(ctx, partition)
	if err != nil {
		return 0, 0, false, false, err
	}
	defer unlock()
	began := time.Now()
	from, paused, err := reactorPosition(ctx, s.reader(ctx), reactor, partition)
	if err != nil || paused {
		return 0, 0, false, paused, err
	}
	records, err := queryRecords(ctx, s.reader(ctx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position > ? ORDER BY position`+limitTo(limit),
		from)
	if err != nil {
		return 0, 0, false, false, err
	}
	read = len(records)
	if read == 0 {
		return 0, 0, false, false, nil
	}
	// The read is what tells that there are events, so the round's span
	// begins with it but is started after it: a round that reads nothing
	// leaves none, and the two statements above are not under it.
	ctx, round := tracing.Advance(ctx, s.tracer, tracing.KindReactor, partition, began)
	defer func() { round.End(err) }()
	round.Read(records, false)
	for done < read {
		n, write, rerr := react(ctx, records[done:])
		if n == 0 {
			return read, done, false, paused, rerr
		}
		// Recorded even when ctx ends, as the process stops: the reactions
		// are done.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
		err := s.inTx(rctx, func(ctx context.Context, tx *sql.Tx) error {
			if write != nil {
				if err := write(ctx, tx); err != nil {
					return err
				}
			}
			at, p, err := reactorPosition(ctx, s.on(tx), reactor, partition)
			if err != nil {
				return err
			}
			paused = p
			if at != from {
				// Another process reacted to them meanwhile: what write
				// did is rolled back.
				return errMoved
			}
			from = int64(records[done+n-1].Position)
			return s.setPosition(ctx, tx, partition, records[done+n-1].Position)
		})
		cancel()
		if errors.Is(err, errMoved) {
			return read, done, false, paused, rerr
		}
		if err != nil {
			return read, done, false, paused, err
		}
		done += n
		if rerr != nil || paused {
			// Failed, or paused since the events were read: no more
			// reactions begin.
			return read, done, false, paused, rerr
		}
	}
	return read, done, false, paused, nil
}

// RetryReaction implements store.Store.
func (s *Store) RetryReaction(ctx context.Context, name string, position uint64, react store.RetryFunc) error {
	unlock, err := s.lock(ctx, name)
	if err != nil {
		return err
	}
	defer unlock()
	var skipped bool
	if err := s.reader(ctx).QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_skipped WHERE name = ? AND position = ?)`,
		name, int64(position)).Scan(&skipped); err != nil {
		return err
	}
	if !skipped {
		return store.ErrNotSkipped
	}
	records, err := queryRecords(ctx, s.reader(ctx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position = ?`, int64(position))
	if err != nil {
		return err
	}
	var write func(context.Context, *sql.Tx) error
	if len(records) > 0 { // else its stream was deleted: nothing is left to react to
		if write, err = react(ctx, records[0]); err != nil {
			return err
		}
	}
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = ? AND position = ?`, name, int64(position)); err != nil {
			return err
		}
		if len(records) == 0 {
			return s.ForgetSteps(ctx, tx, name, position)
		}
		if write == nil {
			return nil
		}
		return write(ctx, tx)
	})
}

// lock takes the named reactor's lock in this process, waiting no longer
// than ctx, and returns what releases it.
func (s *Store) lock(ctx context.Context, name string) (func(), error) {
	s.mu.Lock()
	l, ok := s.locks[name]
	if !ok {
		l = make(chan struct{}, 1)
		s.locks[name] = l
	}
	s.mu.Unlock()
	select {
	case l <- struct{}{}:
		return func() { <-l }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// behind reports whether there are events after the projection's position.
func (s *Store) behind(ctx context.Context, projection string) (bool, error) {
	var behind bool
	err := s.reader(ctx).QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM urdr_events
		WHERE position > coalesce((SELECT position FROM urdr_projections WHERE name = ?), 0))`, projection).Scan(&behind)
	return behind, err
}

func projectionPosition(ctx context.Context, q querier, name string) (int64, error) {
	var position int64
	err := q.QueryRowContext(ctx, `SELECT position FROM urdr_projections WHERE name = ?`, name).Scan(&position)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return position, err
}

// reactorPosition is projectionPosition for a reactor's partition, in a
// statement that also tells whether the reactor is paused.
func reactorPosition(ctx context.Context, q querier, reactor, partition string) (position int64, paused bool, err error) {
	err = q.QueryRowContext(ctx, `
		SELECT coalesce((SELECT position FROM urdr_projections WHERE name = ?), 0),
		       EXISTS (SELECT 1 FROM urdr_paused WHERE name = ?)`, partition, reactor).Scan(&position, &paused)
	return position, paused, err
}

// setPosition records a projection's or reactor's position, forgetting its
// failure at or before it, and announcing NoticeResumed when that failure
// had stopped it, so that the processes stopped on it go on.
func (s *Store) setPosition(ctx context.Context, tx *sql.Tx, name string, position uint64) error {
	rows, err := s.on(tx).QueryContext(ctx, `DELETE FROM urdr_failures WHERE name = ? AND position <= ? RETURNING stopped`, name, int64(position))
	if err != nil {
		return err
	}
	var stopped bool
	for rows.Next() {
		var st bool
		if err := rows.Scan(&st); err != nil {
			_ = rows.Close()
			return err
		}
		stopped = stopped || st
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if stopped {
		s.announce(ctx, coord.NoticeResumed)
	}
	_, err = s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_projections (name, position) VALUES (?, ?)
		ON CONFLICT (name) DO UPDATE SET position = excluded.position`, name, int64(position))
	return err
}

// lastPosition is the highest position ever given to an event, deleted or
// not.
func lastPosition(ctx context.Context, q querier) (uint64, error) {
	var last int64
	err := q.QueryRowContext(ctx, `SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'urdr_events'), 0)`).Scan(&last)
	return uint64(last), err
}

// Reached implements store.Store.
func (s *Store) Reached(ctx context.Context, projection string, position uint64) (bool, error) {
	last, err := lastPosition(ctx, s.reader(ctx))
	if err != nil {
		return false, err
	}
	if position == 0 || position > last {
		return false, store.ErrUnknownPosition
	}
	at, err := projectionPosition(ctx, s.reader(ctx), projection)
	return uint64(at) >= position, err
}

// Retry implements store.Store.
func (s *Store) Retry(ctx context.Context, name string, position uint64, apply func(context.Context, *sql.Tx, store.Record) error) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = ? AND position = ?`, name, int64(position))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotSkipped
		}
		records, err := queryRecords(ctx, s.on(tx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position = ?`, int64(position))
		if err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeAdvanced)
		if len(records) == 0 {
			return nil // its stream was deleted: nothing is left to apply
		}
		return apply(ctx, tx, records[0])
	})
}

// SkipFailed implements store.Store.
func (s *Store) SkipFailed(ctx context.Context, projection string, position uint64, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var at uint64
		var reason string
		err := s.on(tx).QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = ?`, projection).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		from, err := projectionPosition(ctx, s.on(tx), projection)
		if err != nil {
			return err
		}
		var next int64
		err = s.on(tx).QueryRowContext(ctx, `SELECT position FROM urdr_events WHERE position > ? ORDER BY position LIMIT 1`, from).Scan(&next)
		if errors.Is(err, sql.ErrNoRows) || err == nil && uint64(next) != at {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, projection, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestSkipFailed, projection, at, actor); err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeAdvanced)
		s.announce(ctx, coord.NoticeResumed)
		return s.setPosition(ctx, tx, projection, at)
	})
}

// SkipReaction implements store.Store. It waits for a reaction of the
// partition in progress in this process only: a reaction in another
// process (admin.Serve on the same file) that succeeds as the skip commits
// leaves the event listed as skipped although it was reacted to.
func (s *Store) SkipReaction(ctx context.Context, reactor, partition string, position uint64, actor string) error {
	// Waits for a reaction in progress, which may pass the event.
	unlock, err := s.lock(ctx, partition)
	if err != nil {
		return err
	}
	defer unlock()
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var at uint64
		var reason string
		err := s.on(tx).QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = ?`, partition).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		from, err := projectionPosition(ctx, s.on(tx), partition)
		if err != nil {
			return err
		}
		var exists bool
		if err := s.on(tx).QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_events WHERE position = ?)`, int64(at)).Scan(&exists); err != nil {
			return err
		}
		if !exists || int64(at) <= from {
			return store.ErrNotFailing
		}
		if err := s.Skip(ctx, tx, reactor, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestSkipFailed, partition, at, actor); err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeResumed)
		return s.setPosition(ctx, tx, partition, at)
	})
}

// Seed implements store.Store.
func (s *Store) Seed(ctx context.Context, reactor string, current []string, newEventsOnly bool) error {
	return s.seed(ctx, reactor, current, newEventsOnly, false)
}

// SeedNew implements store.Store.
func (s *Store) SeedNew(ctx context.Context, reactor string, current []string, newEventsOnly bool) error {
	return s.seed(ctx, reactor, current, newEventsOnly, true)
}

// seed is Seed, or with newOnly SeedNew: it then leaves a reactor
// something is recorded for as it is.
func (s *Store) seed(ctx context.Context, reactor string, current []string, newEventsOnly, newOnly bool) error {
	list, err := json.Marshal(current)
	if err != nil {
		return err
	}
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var before []string
		var stored string
		err := s.on(tx).QueryRowContext(ctx, `SELECT partitions FROM urdr_reactors WHERE name = ?`, reactor).Scan(&stored)
		if err == nil {
			err = json.Unmarshal([]byte(stored), &before)
		}
		// fresh is whether nothing is recorded for the reactor.
		fresh := false
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Recorded before reactors' names were: every earlier name.
			rows, err := s.on(tx).QueryContext(ctx, `SELECT name FROM urdr_projections WHERE `+partitionsOf, reactor)
			if err != nil {
				return err
			}
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					_ = rows.Close()
					return err
				}
				before = append(before, name)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			fresh = len(before) == 0
		case err != nil:
			return err
		case slices.Equal(before, current):
			return nil
		}
		if newOnly && !fresh {
			return nil
		}
		before = slices.DeleteFunc(before, func(name string) bool { return slices.Contains(current, name) })
		earlier, err := json.Marshal(before)
		if err != nil {
			return err
		}
		if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_failures WHERE name IN (SELECT value FROM json_each(?))`, string(earlier)); err != nil {
			return err
		}
		// A current name goes on from the earliest of the names before,
		// unless it is already further on (a stale position, from when the
		// reactor last had these names, is moved up).
		if _, err := s.on(tx).ExecContext(ctx, `
			INSERT INTO urdr_projections (name, position)
			SELECT c.value, e.position FROM json_each(?2) c
			CROSS JOIN (SELECT min(position) AS position FROM urdr_projections WHERE name IN (SELECT value FROM json_each(?1))) e
			WHERE e.position IS NOT NULL
			ON CONFLICT (name) DO UPDATE SET position = excluded.position WHERE urdr_projections.position < excluded.position`,
			string(earlier), string(list)); err != nil {
			return err
		}
		if fresh && newEventsOnly {
			// The last event stored: positions are in commit order, and
			// this transaction holds the write lock, so every event
			// stored later is after it.
			if _, err := s.on(tx).ExecContext(ctx, `
				INSERT INTO urdr_projections (name, position)
				SELECT c.value, e.position FROM json_each(?) c
				CROSS JOIN (SELECT max(position) AS position FROM urdr_events) e
				WHERE e.position IS NOT NULL
				ON CONFLICT (name) DO NOTHING`, string(list)); err != nil {
				return err
			}
		}
		_, err = s.on(tx).ExecContext(ctx, `
			INSERT INTO urdr_reactors (name, partitions) VALUES (?, ?)
			ON CONFLICT (name) DO UPDATE SET partitions = excluded.partitions`, reactor, string(list))
		return err
	})
}

// partitionsOf is the SQL that tells whether a row's name is one the
// reactor named by ?1 records under: its own, or one of its partitions'.
const partitionsOf = `(name = ?1 OR substr(name, 1, length(?1) + 1) = ?1 || '#')`

// Progress implements store.Store.
func (s *Store) Progress(ctx context.Context, name string) (store.Progress, error) {
	position, err := projectionPosition(ctx, s.reader(ctx), name)
	if err != nil {
		return store.Progress{}, err
	}
	p := store.Progress{Position: uint64(position)}
	var oldest sql.NullInt64
	if err := s.reader(ctx).QueryRowContext(ctx, `SELECT count(*), min(recorded_at) FROM urdr_events WHERE position > ?`, position).
		Scan(&p.Behind, &oldest); err != nil {
		return store.Progress{}, err
	}
	if oldest.Valid {
		p.Oldest = fromMicros(oldest.Int64)
	}
	return p, nil
}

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

// ReportFailure implements store.Store. Its transaction holds the write
// lock, so it and a Pause do not overlap.
func (s *Store) ReportFailure(ctx context.Context, reactor string, f store.Failure) (store.Failure, bool, error) {
	var out store.Failure
	var paused bool
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		out, paused = store.Failure{}, false
		if reactor != "" {
			if err := s.on(tx).QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_paused WHERE name = ?)`, reactor).Scan(&paused); err != nil || paused {
				return err
			}
		}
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
	if err != nil {
		return store.Failure{}, false, err
	}
	return out, paused, nil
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
		s.announce(ctx, coord.NoticeResumed)
		return nil
	})
}

// Pause implements store.Store.
func (s *Store) Pause(ctx context.Context, reactor, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `INSERT INTO urdr_paused (name, paused_at) VALUES (?, ?) ON CONFLICT DO NOTHING`, reactor, now())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrPaused
		}
		if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_failures WHERE `+partitionsOf, reactor); err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestPause, reactor, 0, actor); err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeResumed)
		return nil
	})
}

// Unpause implements store.Store.
func (s *Store) Unpause(ctx context.Context, reactor, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_paused WHERE name = ?`, reactor)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotPaused
		}
		if err := recordDone(ctx, s.on(tx), store.RequestResume, reactor, 0, actor); err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeResumed)
		return nil
	})
}

// Paused implements store.Store.
func (s *Store) Paused(ctx context.Context) ([]string, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `SELECT name FROM urdr_paused ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}
