package sql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// followerLock names the lease a reactor holds while it reacts.
func followerLock(name string) string { return "urdr:follower:" + name }

// Advance implements store.Store. Its transaction locks the projection's
// row first, so that another process advancing it waits and then reads
// after the place this one recorded; the place is still written
// compare-and-set, from the seq the events were read after.
func (s *Store) Advance(ctx context.Context, projection string, limit int, versioned bool, apply store.AdvanceFunc) (int, bool, error) {
	for {
		if ok, err := s.ahead(ctx, projection); err != nil || !ok {
			return 0, false, err
		}
		n, err := s.advance(ctx, projection, limit, versioned, apply)
		switch {
		case errors.Is(err, errRebuilding):
			// Its tables are being put in place: finish that when the
			// process doing it has stopped, or leave it to that one.
			busy, err := s.resolve(ctx, projection)
			if err != nil || busy {
				return 0, busy, err
			}
			// The next round is not the one the notice woke.
			ctx = tracing.WithoutNotice(ctx)
			continue
		case errors.Is(err, errLost):
			return 0, false, nil
		case err != nil:
			return 0, false, err
		}
		return n, false, nil
	}
}

// advance is one round of Advance, once there are events to read (unless
// another process reads them first), in a span.
func (s *Store) advance(ctx context.Context, projection string, limit int, versioned bool, apply store.AdvanceFunc) (n int, err error) {
	ctx, round := tracing.Advance(ctx, s.tracer, tracing.KindProjection, projection, time.Time{})
	defer func() {
		// Neither is the round failing: the tables are put in place and
		// the round runs again, or another process recorded the events.
		if errors.Is(err, errRebuilding) || errors.Is(err, errLost) {
			round.End(nil)
			return
		}
		round.End(err)
	}()
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		n = 0
		from, err := s.lockFollower(ctx, tx, projection)
		if err != nil {
			return err
		}
		// The version is read with the events, once the row is locked:
		// the tables stay in place, with the version recorded, until
		// the transaction ends, since a rebuild waits for it.
		var records []store.Record
		var seqs []int64
		var version *store.ProjectionVersion
		if versioned {
			records, seqs, version, err = s.readVersioned(ctx, tx, projection, from, limit)
		} else {
			records, seqs, err = s.readAfter(ctx, tx, from, limit)
		}
		if err != nil {
			return err
		}
		n = len(records)
		round.Read(records, false)
		if n == 0 {
			return nil
		}
		stmts, err := apply(ctx, tx, records, version)
		if err != nil {
			return err
		}
		round.Statements(len(stmts))
		if err := store.Exec(ctx, tx, stmts); err != nil {
			return err
		}
		resumed, err := s.setFollower(ctx, tx, projection, from, seqs[n-1], records[n-1].Position)
		if err != nil {
			return err
		}
		s.later(tx, followed(true, resumed)...)
		return nil
	})
	return n, err
}

// React implements store.Store. It holds the reactor's lease (the
// store's Leases', or a lock of the database session) rather than a
// transaction, on a connection of its own: nothing is open while react
// runs. The lease spares another process the same reactions, and once it
// is lost react is passed no more events; what keeps them from being
// recorded twice is that the place moves only from the seq they were
// read after, in the transaction of what they write, so the process that
// loses rolls its writes back.
//
// Whether the reactor is paused is read by the statements that begin a
// round anyway: the one that asks whether there is an event to read, and
// the one that reads the place under the lease. The statements that
// record a place return nothing, so a pause made while react has events
// is learnt from its notice (changed): react is then passed no more of
// them, and the next round reads whether the reactor is paused.
func (s *Store) React(ctx context.Context, reactor, partition string, limit int, react store.ReactFunc) (read, done int, held, paused bool, err error) {
	// Before the statements that read whether it is paused, so that a
	// pause they do not see changes it.
	told := s.changed.Load()
	if ok, paused, err := s.reactorAhead(ctx, reactor, partition); err != nil || paused || !ok {
		return 0, 0, false, paused, err
	}
	// As Advance's: the lease, the read, the reactions and what records
	// them are the round's.
	ctx, round := tracing.Advance(ctx, s.tracer, tracing.KindReactor, partition, time.Time{})
	defer func() { round.End(err) }()
	err = s.withLease(ctx, followerLock(partition), 0, func(conn *sql.Conn, lost <-chan struct{}) error {
		from, p, err := s.reactorSeq(ctx, conn, reactor, partition)
		if err != nil {
			return err
		}
		if paused = p; paused {
			round.Read(nil, false)
			return nil
		}
		records, seqs, err := s.readAfter(ctx, conn, from, limit)
		if err != nil {
			return err
		}
		read = len(records)
		round.Read(records, false)
		// react goes on through the events it is not done with, without
		// reading them again.
		for done < read {
			if gone(lost) || s.changed.Load() != told {
				// Another process may hold the lease by now, or the
				// reactor may be paused: the rest are read again, if it
				// is not.
				return nil
			}
			n, write, rerr := react(ctx, records[done:])
			if n == 0 {
				return rerr
			}
			seq, position := seqs[done+n-1], records[done+n-1].Position
			// Recorded even when ctx ends, as the process stops: the
			// reactions are done.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
			if write == nil {
				// Reactors are not awaited, so their advancing is not
				// announced.
				var resumed bool
				if resumed, err = s.setFollower(rctx, conn, partition, from, seq, position); err == nil {
					s.announce(ctx, followed(false, resumed)...)
				}
			} else {
				err = s.inConnTx(rctx, conn, func(tx *sql.Tx) error {
					if err := write(rctx, tx); err != nil {
						return err
					}
					resumed, err := s.setFollower(rctx, tx, partition, from, seq, position)
					if err != nil {
						return err
					}
					s.later(tx, followed(false, resumed)...)
					return nil
				})
			}
			cancel()
			if errors.Is(err, errLost) {
				// Another process recorded them meanwhile.
				return rerr
			}
			if err != nil {
				return err
			}
			done, from = done+n, seq
			if rerr != nil {
				return rerr
			}
		}
		return nil
	})
	return read, done, false, paused, err
}

// RetryReaction implements store.Store. The lease spares another process
// retrying the same event the reaction; of two that react all the same,
// the one that finds the entry forgotten rolls its write back. One of the
// store's Leases that a reactor keeps taking is waited for for a while
// only, and the database's lock taken instead.
func (s *Store) RetryReaction(ctx context.Context, name string, position uint64, react store.RetryFunc) error {
	return s.withLease(ctx, followerLock(name), relay.BriefWait, func(conn *sql.Conn, _ <-chan struct{}) error {
		var skipped int
		if err := s.row(ctx, conn, `SELECT count(*) FROM urdr_skipped WHERE name = ? AND position = ?`,
			name, int64(position)).Scan(&skipped); err != nil {
			return err
		}
		if skipped == 0 {
			return store.ErrNotSkipped
		}
		r, err := s.event(ctx, conn, position)
		var write func(context.Context, *sql.Tx) error
		deleted := errors.Is(err, sql.ErrNoRows)
		switch {
		case deleted: // its stream was deleted: nothing is left to react to
		case err != nil:
			return err
		default:
			if write, err = react(ctx, r); err != nil {
				return err
			}
		}
		return s.inConnTx(ctx, conn, func(tx *sql.Tx) error {
			n, err := s.exec(ctx, tx, `DELETE FROM urdr_skipped WHERE name = ? AND position = ?`, name, int64(position))
			if err != nil {
				return err
			}
			if n == 0 {
				// Another process retried it meanwhile.
				return store.ErrNotSkipped
			}
			if deleted {
				return s.ForgetSteps(ctx, tx, name, position)
			}
			if write == nil {
				return nil
			}
			return write(ctx, tx)
		})
	})
}

// gone reports whether the channel, a lease's Lost, is closed; a nil one
// never is.
func gone(lost <-chan struct{}) bool {
	select {
	case <-lost:
		return true
	default:
		return false
	}
}

// ahead reports whether there is an event to read after the projection's
// or reactor's place, in one statement outside a transaction: a follower
// is woken often with nothing to read. ORDER BY seq has the database read
// seq's index from the place: without it PostgreSQL does not know the
// place when it plans and scans the whole table, which, with nothing
// after the place, finds nothing only at its end.
func (s *Store) ahead(ctx context.Context, name string) (bool, error) {
	var one int
	err := s.row(ctx, s.db, `
		SELECT 1 FROM urdr_events
		WHERE seq > coalesce((SELECT seq FROM urdr_projections WHERE name = ?), 0)
		ORDER BY seq LIMIT 1`, name).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// reactorAhead is ahead for a reactor's partition, in a statement that
// also tells whether the reactor is paused; there is then nothing for it
// to read, whatever is after its place.
func (s *Store) reactorAhead(ctx context.Context, reactor, partition string) (ahead, paused bool, err error) {
	var pauses int
	var one sql.NullInt64
	err = s.row(ctx, s.db, `
		SELECT (SELECT count(*) FROM urdr_paused WHERE name = ?),
		       (SELECT 1 FROM urdr_events
		        WHERE seq > coalesce((SELECT seq FROM urdr_projections WHERE name = ?), 0)
		        ORDER BY seq LIMIT 1)`, reactor, partition).Scan(&pauses, &one)
	return one.Valid, pauses > 0, err
}

// reactorSeq is followerSeq for a reactor's partition, in a statement
// that also tells whether the reactor is paused.
func (s *Store) reactorSeq(ctx context.Context, q Querier, reactor, partition string) (seq int64, paused bool, err error) {
	var pauses int
	err = s.row(ctx, q, `
		SELECT coalesce((SELECT seq FROM urdr_projections WHERE name = ?), 0),
		       (SELECT count(*) FROM urdr_paused WHERE name = ?)`, partition, reactor).Scan(&seq, &pauses)
	return seq, pauses > 0, err
}

// followerSeq reads the seq of the last event the projection or reactor
// passed, or 0.
func (s *Store) followerSeq(ctx context.Context, q Querier, name string) (int64, error) {
	var seq int64
	err := s.row(ctx, q, `SELECT seq FROM urdr_projections WHERE name = ?`, name).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

// lockFollower locks the projection's or reactor's row until the
// transaction ends, making it at 0 when there is none, and returns its
// seq. Where tables are rebuilt in a shadow, it is errRebuilding while
// the projection's new tables wait to be put in place.
func (s *Store) lockFollower(ctx context.Context, tx *sql.Tx, name string) (int64, error) {
	_, rebuilder := s.d.(Rebuilder)
	seq, rebuilding, _, err := s.lockPlace(ctx, tx, name, rebuilder)
	if err != nil {
		return 0, err
	}
	if rebuilding {
		return 0, errRebuilding
	}
	if st := s.state(tx); rebuilder && st != nil {
		st.follows = name
	}
	return seq, nil
}

// lockPlaceRebuilding is lockPlace's statement that also tells whether
// the projection has a row of urdr_rebuilds. That row must be read as
// it is once the projection's is locked, not as it was when the
// statement began: the rebuild records it and then waits for the
// holders of the projection's row (awaitFollower), so a transaction that
// was waiting for that row with it has to find it. It is, in the one
// statement: the join reads urdr_rebuilds by the name of the row it has
// locked, so after the wait, and InnoDB at READ COMMITTED reads it with
// a view made then. (A count read by its own argument could be made
// before the wait.) This holds for InnoDB, which is the only database
// with a Rebuilder; PostgreSQL rechecks only the locked row after the
// wait and reads the joined one as it was when the statement began.
const lockPlaceRebuilding = `
	SELECT p.seq, r.name IS NOT NULL FROM urdr_projections p
	LEFT JOIN urdr_rebuilds r ON r.name = p.name
	WHERE p.name = ? FOR UPDATE OF p`

// lockPlace locks the projection's or reactor's row until the
// transaction ends, and returns its seq; it makes the row at 0 when
// there is none, which it reports. With rebuilds it also reports whether
// the projection's new tables wait to be put in place.
func (s *Store) lockPlace(ctx context.Context, tx *sql.Tx, name string, rebuilds bool) (seq int64, rebuilding, made bool, err error) {
	// Until the row is there to lock: a reset deletes it, so a
	// transaction that waited for the row, or for another's insert of
	// it, may find none again, once for each reset that ran meanwhile.
	for ctx.Err() == nil {
		var err error
		if rebuilds {
			err = s.row(ctx, tx, lockPlaceRebuilding, name).Scan(&seq, &rebuilding)
		} else {
			err = s.row(ctx, tx, `SELECT seq FROM urdr_projections WHERE name = ? FOR UPDATE`, name).Scan(&seq)
		}
		if err == nil {
			return seq, rebuilding, made, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return 0, false, false, err
		}
		// Another transaction inserting it makes this one wait for it.
		n, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_projections (name, seq, position) VALUES (?, 0, 0)`), name)
		if err != nil {
			return 0, false, false, err
		}
		made = made || n > 0
	}
	return 0, false, false, ctx.Err()
}

// following runs fn in a transaction that holds the projection's or
// reactor's row (lockFollower), with its seq. While the projection's new
// tables wait to be put in place it does not run fn: it finishes that
// when the process doing it has stopped, and waits for it otherwise,
// until ctx ends.
func (s *Store) following(ctx context.Context, name string, fn func(tx *sql.Tx, from int64) error) error {
	for {
		err := s.inTx(ctx, func(tx *sql.Tx) error {
			from, err := s.lockFollower(ctx, tx, name)
			if err != nil {
				return err
			}
			return fn(tx, from)
		})
		if !errors.Is(err, errRebuilding) {
			return err
		}
		busy, err := s.resolve(ctx, name)
		if err != nil {
			return err
		}
		if !busy {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// setFollower records a projection's or reactor's place, only if it is
// still at the seq its events were read after (errLost otherwise), and
// forgets its failure unless the event it failed on is still ahead. It
// reports whether it forgot one, for NoticeResumed to tell the processes
// that stopped on it to go on.
func (s *Store) setFollower(ctx context.Context, q Querier, name string, from, seq int64, position uint64) (bool, error) {
	n, err := s.exec(ctx, q, `UPDATE urdr_projections SET seq = ?, position = ? WHERE name = ? AND seq = ?`,
		seq, int64(position), name, from)
	if err != nil {
		return false, err
	}
	if n == 0 {
		if from != 0 {
			return false, errLost
		}
		n, err = s.exec(ctx, q, s.d.InsertIgnore(`INSERT INTO urdr_projections (name, seq, position) VALUES (?, ?, ?)`),
			name, seq, int64(position))
		if err != nil {
			return false, err
		}
		if n == 0 {
			return false, errLost
		}
	}
	n, err = s.exec(ctx, q, `
		DELETE FROM urdr_failures WHERE name = ? AND NOT EXISTS (
			SELECT 1 FROM urdr_events e WHERE e.position = urdr_failures.position AND e.seq > ?)`, name, seq)
	if err != nil || n == 0 {
		return false, err
	}
	return true, s.resumes(ctx, q)
}

// resumes counts a change NoticeResumed announces, in the transaction
// that makes it, for the other processes' polls: a failure recorded and
// forgotten between two polls leaves nothing else to see.
func (s *Store) resumes(ctx context.Context, q Querier) error {
	_, err := s.exec(ctx, q, `UPDATE urdr_resumes SET n = n + 1 WHERE id = 1`)
	return err
}

// followed is what to announce after setFollower: NoticeAdvanced for a
// projection, which queries await, and NoticeResumed when it resumed.
func followed(advanced, resumed bool) []coord.Notice {
	var ns []coord.Notice
	if advanced {
		ns = append(ns, coord.NoticeAdvanced)
	}
	if resumed {
		ns = append(ns, coord.NoticeResumed)
	}
	return ns
}

// Retry implements store.Store.
func (s *Store) Retry(ctx context.Context, name string, position uint64, apply func(context.Context, *sql.Tx, store.Record) error) error {
	in := func(fn func(tx *sql.Tx) error) error { return s.inTx(ctx, fn) }
	if _, ok := s.d.(Rebuilder); ok {
		// Not while the projection's new tables wait to be put in place:
		// it starts over there, and would read the event again. It waits
		// for them, and a rebuild waits for this transaction as it does
		// for one that advances the projection.
		in = func(fn func(tx *sql.Tx) error) error {
			return s.following(ctx, name, func(tx *sql.Tx, _ int64) error { return fn(tx) })
		}
	}
	return in(func(tx *sql.Tx) error {
		// Deleted first: a concurrent retry waits here, then finds nothing.
		n, err := s.exec(ctx, tx, `DELETE FROM urdr_skipped WHERE name = ? AND position = ?`, name, int64(position))
		if err != nil {
			return err
		}
		if n == 0 {
			return store.ErrNotSkipped
		}
		r, err := s.event(ctx, tx, position)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // its stream was deleted: nothing is left to apply
		}
		if err != nil {
			return err
		}
		return apply(ctx, tx, r)
	})
}

// failing reads, in a transaction that locked the follower's row, the
// event the follower fails on and its error: ErrNotFailing when it fails
// on none, or on another than the one at the position (unless that is 0).
func (s *Store) failing(ctx context.Context, tx *sql.Tx, name string, position uint64) (uint64, string, error) {
	var at uint64
	var reason string
	err := s.row(ctx, tx, `SELECT position, error FROM urdr_failures WHERE name = ?`, name).Scan(&at, &reason)
	if errors.Is(err, sql.ErrNoRows) || err == nil && position != 0 && position != at {
		return 0, "", store.ErrNotFailing
	}
	return at, reason, err
}

// SkipFailed implements store.Store.
func (s *Store) SkipFailed(ctx context.Context, projection string, position uint64, actor string) error {
	return s.following(ctx, projection, func(tx *sql.Tx, from int64) error {
		at, reason, err := s.failing(ctx, tx, projection, position)
		if err != nil {
			return err
		}
		// The event must be the next one the projection reads.
		var next uint64
		var seq int64
		err = s.row(ctx, tx, `SELECT position, seq FROM urdr_events WHERE seq > ? ORDER BY seq LIMIT 1`, from).Scan(&next, &seq)
		if errors.Is(err, sql.ErrNoRows) || err == nil && next != at {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, projection, at, reason); err != nil {
			return err
		}
		if err := s.recordDone(ctx, tx, store.RequestSkipFailed, projection, at, actor); err != nil {
			return err
		}
		if _, err := s.setFollower(ctx, tx, projection, from, seq, at); err != nil {
			return err
		}
		if err := s.resumes(ctx, tx); err != nil {
			return err
		}
		s.later(tx, coord.NoticeAdvanced, coord.NoticeResumed)
		return nil
	})
}

// SkipReaction implements store.Store.
func (s *Store) SkipReaction(ctx context.Context, reactor, partition string, position uint64, actor string) error {
	// Waits for a reaction in progress (React holds the lease while it
	// reacts), which may pass the event; for a while only under the
	// store's Leases, which a busy reactor may not leave free for long
	// enough to take. The place is recorded compare-and-set either way.
	return s.withLease(ctx, followerLock(partition), relay.BriefWait, func(conn *sql.Conn, _ <-chan struct{}) error {
		return s.inConnTx(ctx, conn, func(tx *sql.Tx) error {
			// The reactor's row first, shared, as ReportFailure locks
			// it: a Pause or a Seed that forgot the failure has
			// committed, and it is not found; one that comes later
			// waits until the skip and the place are recorded.
			if _, err := s.lockReactor(ctx, tx, reactor, `FOR SHARE`); err != nil {
				return err
			}
			from, err := s.lockFollower(ctx, tx, partition)
			if err != nil {
				return err
			}
			at, reason, err := s.failing(ctx, tx, partition, position)
			if err != nil {
				return err
			}
			// The partition read the event to fail on it; the events
			// before it that it has not recorded are other partitions'.
			var seq sql.NullInt64
			err = s.row(ctx, tx, `SELECT seq FROM urdr_events WHERE position = ?`, int64(at)).Scan(&seq)
			if errors.Is(err, sql.ErrNoRows) || err == nil && (!seq.Valid || seq.Int64 <= from) {
				return store.ErrNotFailing
			}
			if err != nil {
				return err
			}
			if err := s.Skip(ctx, tx, reactor, at, reason); err != nil {
				return err
			}
			if err := s.recordDone(ctx, tx, store.RequestSkipFailed, partition, at, actor); err != nil {
				return err
			}
			if _, err := s.setFollower(ctx, tx, partition, from, seq.Int64, at); err != nil {
				return err
			}
			if err := s.resumes(ctx, tx); err != nil {
				return err
			}
			s.later(tx, coord.NoticeResumed)
			return nil
		})
	})
}

// Reached implements store.Store. An event that is not sequenced yet is
// not reached.
func (s *Store) Reached(ctx context.Context, name string, position uint64) (bool, error) {
	seq, err := s.place(ctx, s.db, position)
	if errors.Is(err, sql.ErrNoRows) {
		return false, store.ErrUnknownPosition
	}
	if err != nil || !seq.Valid {
		return false, err
	}
	at, err := s.followerSeq(ctx, s.db, name)
	return at >= seq.Int64, err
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// The reactor's row is what two processes seeding it take turns
		// on.
		stored, err := s.lockReactor(ctx, tx, reactor, `FOR UPDATE`)
		if err != nil {
			return err
		}
		var before []string
		// fresh is whether nothing is recorded for the reactor.
		fresh := false
		if stored.Valid {
			if err := json.Unmarshal([]byte(stored.String), &before); err != nil {
				return err
			}
			if slices.Equal(before, current) {
				return nil
			}
		} else {
			// Recorded before reactors' names were: every earlier name.
			rows, err := s.query(ctx, tx, `SELECT name FROM urdr_projections WHERE `+partitionsOf, partitionsOfArgs(reactor)...)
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
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return err
			}
			fresh = len(before) == 0
		}
		if newOnly && !fresh {
			return nil
		}
		before = slices.DeleteFunc(before, func(name string) bool { return slices.Contains(current, name) })
		if len(before) > 0 {
			if _, err := s.exec(ctx, tx, `DELETE FROM urdr_failures WHERE name IN (`+placeholders(len(before))+`)`, anys(before)...); err != nil {
				return err
			}
			// A current name goes on from the earliest of the names
			// before, unless it is already further on (a stale place,
			// from when the reactor last had these names, is moved up).
			var seq, position int64
			err := s.row(ctx, tx, `
				SELECT seq, position FROM urdr_projections WHERE name IN (`+placeholders(len(before))+`)
				ORDER BY seq LIMIT 1`, anys(before)...).Scan(&seq, &position)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err == nil {
				for _, name := range current {
					n, err := s.exec(ctx, tx, `UPDATE urdr_projections SET seq = ?, position = ? WHERE name = ? AND seq < ?`,
						seq, position, name, seq)
					if err != nil {
						return err
					}
					if n > 0 {
						continue
					}
					if _, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_projections (name, seq, position) VALUES (?, ?, ?)`),
						name, seq, position); err != nil {
						return err
					}
				}
			}
		}
		if fresh && newEventsOnly {
			// The last event numbered: one that committed and is not
			// numbered yet gets a seq after it, and is read.
			var seq, position int64
			err := s.row(ctx, tx, `SELECT seq, position FROM urdr_events WHERE seq IS NOT NULL ORDER BY seq DESC LIMIT 1`).Scan(&seq, &position)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err == nil {
				for _, name := range current {
					if _, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_projections (name, seq, position) VALUES (?, ?, ?)`),
						name, seq, position); err != nil {
						return err
					}
				}
			}
		}
		_, err = s.exec(ctx, tx, `UPDATE urdr_reactors SET partitions = ? WHERE name = ?`, string(list), reactor)
		return err
	})
}

// lockReactor locks the reactor's row of urdr_reactors until the
// transaction ends, as lock says (FOR UPDATE, or FOR SHARE with the
// others that share it), making the row with no names when there is
// none, and returns the names recorded. The row is what the
// transactions that must not overlap for a reactor take turns on: the
// ones that seed it and the one that pauses it, which lock it FOR
// UPDATE, and the ones that record a failure of one of its partitions
// or skip the event one fails on, which share it. They lock it before
// any follower's row, so that they do not wait for each other in a
// circle. Seed and Pause wait behind the ones that share it, which are
// rare: a failing partition records its failure about once a minute,
// and a skip is an operator's, or a partition giving up.
func (s *Store) lockReactor(ctx context.Context, tx *sql.Tx, reactor, lock string) (sql.NullString, error) {
	var stored sql.NullString
	for ctx.Err() == nil {
		err := s.row(ctx, tx, `SELECT partitions FROM urdr_reactors WHERE name = ? `+lock, reactor).Scan(&stored)
		if !errors.Is(err, sql.ErrNoRows) {
			return stored, err
		}
		// Another transaction inserting it makes this one wait for it.
		if _, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_reactors (name, partitions) VALUES (?, NULL)`), reactor); err != nil {
			return stored, err
		}
	}
	return stored, ctx.Err()
}

// partitionsOf is the SQL that tells whether a row's name is one a
// reactor records under, its own or one of its partitions', with the
// arguments partitionsOfArgs returns for the reactor.
const partitionsOf = `(name = ? OR substr(name, 1, ?) = ?)`

func partitionsOfArgs(reactor string) []any {
	prefix := reactor + "#"
	return []any{reactor, utf8.RuneCountInString(prefix), prefix}
}

// Progress implements store.Store. The events committed and not yet
// sequenced count as not passed.
func (s *Store) Progress(ctx context.Context, name string) (store.Progress, error) {
	var p store.Progress
	var seq int64
	err := s.row(ctx, s.db, `SELECT seq, position FROM urdr_projections WHERE name = ?`, name).Scan(&seq, &p.Position)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return store.Progress{}, err
	}
	for _, q := range []struct {
		where string
		args  []any
	}{
		{`seq > ?`, []any{seq}},
		{`seq IS NULL AND position > (SELECT low FROM urdr_log WHERE id = 1)`, nil},
	} {
		var behind uint64
		var oldest sql.NullInt64
		if err := s.row(ctx, s.db, `SELECT count(*), min(recorded_at) FROM urdr_events WHERE `+q.where, q.args...).Scan(&behind, &oldest); err != nil {
			return store.Progress{}, err
		}
		p.Behind += behind
		if oldest.Valid && (p.Oldest.IsZero() || fromMicros(oldest.Int64).Before(p.Oldest)) {
			p.Oldest = fromMicros(oldest.Int64)
		}
	}
	return p, nil
}

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error {
	_, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_skipped (name, position, error, recorded_at) VALUES (?, ?, ?, `+s.now()+`)`),
		name, int64(position), reason)
	return err
}

// Skipped implements store.Store.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.query(ctx, s.db, `SELECT position, error, recorded_at FROM urdr_skipped WHERE name = ? ORDER BY position`, name)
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

// ReportFailure implements store.Store. It locks the follower's row, so
// that it sees the place of a process that passed the event meanwhile.
// For a reactor's partition it locks the reactor's row first, which Pause
// locks too: it then sees a pause that committed, and a pause that comes
// after it sees the failure, and forgets it.
func (s *Store) ReportFailure(ctx context.Context, reactor string, f store.Failure) (store.Failure, bool, error) {
	var out store.Failure
	var paused bool
	in := s.following
	if reactor != "" {
		in = func(ctx context.Context, name string, fn func(tx *sql.Tx, from int64) error) error {
			return s.inTx(ctx, func(tx *sql.Tx) error {
				paused = false
				if _, err := s.lockReactor(ctx, tx, reactor, `FOR SHARE`); err != nil {
					return err
				}
				var pauses int
				if err := s.row(ctx, tx, `SELECT count(*) FROM urdr_paused WHERE name = ?`, reactor).Scan(&pauses); err != nil {
					return err
				}
				if paused = pauses > 0; paused {
					return nil
				}
				from, err := s.lockFollower(ctx, tx, name)
				if err != nil {
					return err
				}
				return fn(tx, from)
			})
		}
	}
	err := in(ctx, f.Name, func(tx *sql.Tx, from int64) error {
		out = store.Failure{}
		if f.Position != 0 {
			// Only for an event still ahead, and for a stop, the next one
			// read.
			var seq sql.NullInt64
			err := s.row(ctx, tx, `SELECT seq FROM urdr_events WHERE position = ?`, int64(f.Position)).Scan(&seq)
			if errors.Is(err, sql.ErrNoRows) || err == nil && (!seq.Valid || seq.Int64 <= from) {
				return nil
			}
			if err != nil {
				return err
			}
			if f.Stopped {
				var next uint64
				if err := s.row(ctx, tx, `SELECT position FROM urdr_events WHERE seq > ? ORDER BY seq LIMIT 1`, from).Scan(&next); err != nil {
					return err
				}
				if next != f.Position {
					return nil
				}
			}
		}
		var at int64
		var was store.Failure
		err := scanFailure(s.row(ctx, tx, `SELECT `+failureColumns+` FROM urdr_failures WHERE name = ?`, f.Name), &was)
		recorded := err == nil
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := s.row(ctx, tx, `SELECT `+s.now()).Scan(&at); err != nil {
			return err
		}
		switch {
		case recorded && was.Stopped && !f.Stopped:
			// A stop is not replaced by a failure that did not stop.
			return nil
		case recorded:
			since := at
			if was.Position == f.Position {
				since = was.Since.UnixMicro()
			}
			if _, err := s.exec(ctx, tx, `UPDATE urdr_failures SET position = ?, error = ?, stopped = ?, since = ?, updated_at = ? WHERE name = ?`,
				int64(f.Position), f.Error, f.Stopped, since, at, f.Name); err != nil {
				return err
			}
			out = store.Failure{Name: f.Name, Position: f.Position, Error: f.Error, Stopped: f.Stopped, Since: fromMicros(since), UpdatedAt: fromMicros(at)}
		default:
			if _, err := s.exec(ctx, tx, `INSERT INTO urdr_failures (name, position, error, stopped, since, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
				f.Name, int64(f.Position), f.Error, f.Stopped, at, at); err != nil {
				return err
			}
			out = store.Failure{Name: f.Name, Position: f.Position, Error: f.Error, Stopped: f.Stopped, Since: fromMicros(at), UpdatedAt: fromMicros(at)}
		}
		return nil
	})
	if err != nil {
		return store.Failure{}, false, err
	}
	return out, paused, nil
}

// Failures implements store.Store.
func (s *Store) Failures(ctx context.Context) ([]store.Failure, error) {
	rows, err := s.query(ctx, s.db, `SELECT `+failureColumns+` FROM urdr_failures ORDER BY name`)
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		var at int64
		err := s.row(ctx, tx, `SELECT position FROM urdr_failures WHERE name = ? AND stopped FOR UPDATE`, projection).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if _, err := s.exec(ctx, tx, `DELETE FROM urdr_failures WHERE name = ?`, projection); err != nil {
			return err
		}
		if err := s.recordDone(ctx, tx, store.RequestResume, projection, uint64(at), actor); err != nil {
			return err
		}
		if err := s.resumes(ctx, tx); err != nil {
			return err
		}
		s.later(tx, coord.NoticeResumed)
		return nil
	})
}

// Pause implements store.Store. It locks the reactor's row, as
// ReportFailure does for one of its partitions, so that no failure of
// theirs is recorded as it forgets them.
func (s *Store) Pause(ctx context.Context, reactor, actor string) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := s.lockReactor(ctx, tx, reactor, `FOR UPDATE`); err != nil {
			return err
		}
		n, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_paused (name, paused_at) VALUES (?, `+s.now()+`)`), reactor)
		if err != nil {
			return err
		}
		if n == 0 {
			return store.ErrPaused
		}
		// The failures of the reactor's partitions are found by a read
		// that locks nothing and deleted by their names, the table's
		// key: a DELETE by the names' beginning would read every row of
		// the table, which InnoDB locks as it reads them, so it would
		// wait for every transaction recording a failure. None of the
		// reactor's is recorded between the two statements: the
		// transactions that record them wait for the reactor's row.
		rows, err := s.query(ctx, tx, `SELECT name FROM urdr_failures WHERE `+partitionsOf, partitionsOfArgs(reactor)...)
		if err != nil {
			return err
		}
		var failing []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				_ = rows.Close()
				return err
			}
			failing = append(failing, name)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if len(failing) > 0 {
			if _, err := s.exec(ctx, tx, `DELETE FROM urdr_failures WHERE name IN (`+placeholders(len(failing))+`)`, anys(failing)...); err != nil {
				return err
			}
		}
		return s.pausing(ctx, tx, store.RequestPause, reactor, actor)
	})
	if err == nil {
		// This process's reactors learn of it without waiting for the
		// notice.
		s.changed.Add(1)
	}
	return err
}

// Unpause implements store.Store.
func (s *Store) Unpause(ctx context.Context, reactor, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		n, err := s.exec(ctx, tx, `DELETE FROM urdr_paused WHERE name = ?`, reactor)
		if err != nil {
			return err
		}
		if n == 0 {
			return store.ErrNotPaused
		}
		return s.pausing(ctx, tx, store.RequestResume, reactor, actor)
	})
}

// pausing is what Pause and Unpause do alike, in their transaction: it
// records the request and announces the change, counted for the other
// processes' polls.
func (s *Store) pausing(ctx context.Context, tx *sql.Tx, kind store.RequestKind, reactor, actor string) error {
	if err := s.recordDone(ctx, tx, kind, reactor, 0, actor); err != nil {
		return err
	}
	if err := s.resumes(ctx, tx); err != nil {
		return err
	}
	s.later(tx, coord.NoticeResumed)
	return nil
}

// Paused implements store.Store.
func (s *Store) Paused(ctx context.Context) ([]string, error) {
	rows, err := s.query(ctx, s.db, `SELECT name FROM urdr_paused ORDER BY name`)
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
