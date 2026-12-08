package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// errLost is a follower's position having moved since its events were
// read: another process recorded them.
var errLost = errors.New("postgres: another process moved the position")

// Advance implements store.Store.
//
// Events are read in (tx_id, position) order, and only from transactions
// older than every transaction still running: an event's transaction may
// commit after one with a later position, and reading by position alone
// would pass it over.
//
// The transaction's advisory lock makes another process advancing the
// projection wait, and then read after the position this one recorded;
// the position is still written compare-and-set, from the place the
// events were read after. The statements apply returns are sent with
// that compare-and-set, together (setFollowerAfter).
func (s *Store) Advance(ctx context.Context, projection string, limit int, versioned bool, apply store.Apply) (n int, held bool, err error) {
	if ok, held, err := s.ahead(ctx, projection); err != nil || !ok {
		return 0, held, err
	}
	// From here on there are events to read, unless another process
	// reads them first: the round has a span.
	ctx, round := tracing.Advance(ctx, s.tracer, tracing.KindProjection, projection, time.Time{})
	defer func() { round.End(err) }()
	if apply.Tx == nil {
		var resumed bool
		n, held, resumed, err = s.advanceQueued(ctx, round, projection, limit, versioned, apply.Queue)
		if errors.Is(err, errLost) {
			return 0, held, nil
		}
		if err != nil {
			return 0, held, err
		}
		if n > 0 {
			s.announce(ctx, followed(true, resumed)...)
		}
		return n, held, nil
	}
	// On a connection of its own, for lockedRead to send its statements
	// together on.
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = conn.Close() }()
	err = s.inConnTx(ctx, conn, func(tx *sql.Tx) error {
		records, txIDs, from, h, version, err := lockedRead(ctx, conn, projection, limit, versioned)
		if err != nil {
			return err
		}
		held = h
		n = len(records)
		round.Read(records, held)
		if n == 0 {
			return nil
		}
		stmts, err := apply.Run(ctx, tx, records, version)
		if err != nil {
			return err
		}
		round.Statements(stmts)
		resumed, err := setFollower(ctx, tx, projection, from, txIDs[n-1], records[n-1].Position)
		if err != nil {
			return err
		}
		return s.later(ctx, tx, followed(true, resumed)...)
	})
	if errors.Is(err, errLost) {
		return 0, held, nil
	}
	return n, held, err
}

// setFollowerFnSQL calls urdr_set_follower, which raises UR004 when
// another process moved the position so a pipelined COMMIT after it does
// not apply.
const setFollowerFnSQL = `SELECT urdr_set_follower($1, $2::xid8, $3, $4::xid8, $5)`

// followerError maps urdr_set_follower's UR004 to errLost.
func followerError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == codeLost {
		return errLost
	}
	return err
}

// advanceQueued runs an Advance round whose handlers all queue statements
// on a native pgx connection in two round trips: BEGIN + lock + [version]
// + read in the first batch, and statements + urdr_set_follower + COMMIT
// in the second.
func (s *Store) advanceQueued(ctx context.Context, round tracing.Round, projection string, limit int, versioned bool,
	queue func(context.Context, []store.Record, *store.ProjectionVersion) ([]store.Statement, error)) (n int, held, resumed bool, err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return 0, false, false, err
	}
	c := conn.Conn()
	committed := false
	defer func() {
		if !committed && c.PgConn().TxStatus() != 'I' {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_, rerr := c.Exec(rctx, "ROLLBACK")
			cancel()
			if rerr != nil {
				_ = c.Close(context.Background())
			}
		}
		conn.Release()
	}()
	// Round trip 1: BEGIN, advisory lock, optional version check, read.
	pbuf := getPipelineBuf()
	defer putPipelineBuf(pbuf)
	pbuf.qq[0] = pgx.QueuedQuery{SQL: "BEGIN"}
	pbuf.ptrs[0] = &pbuf.qq[0]
	pbuf.args[0] = projection
	pbuf.qq[1] = pgx.QueuedQuery{SQL: `SELECT pg_advisory_xact_lock(` + followerLock + `)`, Arguments: pbuf.args[0:1]}
	pbuf.ptrs[1] = &pbuf.qq[1]
	idx := 2
	if versioned {
		pbuf.args[1] = projection
		pbuf.qq[idx] = pgx.QueuedQuery{SQL: projectionVersionSQL, Arguments: pbuf.args[1:2]}
		pbuf.ptrs[idx] = &pbuf.qq[idx]
		idx++
	}
	pbuf.args[2] = limit
	pbuf.args[3] = projection
	pbuf.qq[idx] = pgx.QueuedQuery{SQL: followerRead, Arguments: pbuf.args[2:4]}
	pbuf.ptrs[idx] = &pbuf.qq[idx]
	pbuf.b.QueuedQueries = pbuf.ptrs[:idx+1]
	results := c.SendBatch(ctx, &pbuf.b)
	if _, err := results.Exec(); err != nil {
		_ = results.Close()
		return 0, false, false, err
	}
	if _, err := results.Exec(); err != nil {
		_ = results.Close()
		return 0, false, false, err
	}
	var version *store.ProjectionVersion
	if versioned {
		var v store.ProjectionVersion
		switch err := results.QueryRow().Scan(&v.Version, &v.Digest); {
		case err == nil:
			version = &v
		case !errors.Is(err, pgx.ErrNoRows):
			_ = results.Close()
			return 0, false, false, err
		}
	}
	rows, err := results.Query()
	if err != nil {
		_ = results.Close()
		return 0, false, false, err
	}
	records, txIDs, held, from, _, err := scanAfter(rows)
	rows.Close()
	if err != nil {
		_ = results.Close()
		return 0, false, false, err
	}
	if err := results.Close(); err != nil {
		return 0, false, false, err
	}
	n = len(records)
	round.Read(records, held)
	if n == 0 {
		return 0, held, false, nil
	}
	var stmts []store.Statement
	if queue != nil {
		stmts, err = queue(ctx, records, version)
		if err != nil {
			return 0, held, false, err
		}
	}
	round.Statements(len(stmts))
	// Round trip 2: queued statements, CAS position (raising UR004 on loss), COMMIT.
	pbuf.args[0] = projection
	pbuf.args[1] = txIDs[n-1]
	pbuf.args[2] = int64(records[n-1].Position)
	pbuf.args[3] = from.txID
	pbuf.args[4] = from.position
	if total := len(stmts) + 2; total <= len(pbuf.qq) {
		for i, st := range stmts {
			pbuf.qq[i] = pgx.QueuedQuery{SQL: st.Query, Arguments: st.Args}
			pbuf.ptrs[i] = &pbuf.qq[i]
		}
		pbuf.qq[len(stmts)] = pgx.QueuedQuery{SQL: setFollowerFnSQL, Arguments: pbuf.args[0:5]}
		pbuf.ptrs[len(stmts)] = &pbuf.qq[len(stmts)]
		pbuf.qq[len(stmts)+1] = pgx.QueuedQuery{SQL: "COMMIT"}
		pbuf.ptrs[len(stmts)+1] = &pbuf.qq[len(stmts)+1]
		pbuf.b.QueuedQueries = pbuf.ptrs[:total]
	} else {
		pbuf.b.QueuedQueries = make([]*pgx.QueuedQuery, 0, total)
		for _, st := range stmts {
			pbuf.b.Queue(st.Query, st.Args...)
		}
		pbuf.b.Queue(setFollowerFnSQL, pbuf.args[0:5]...)
		pbuf.b.Queue("COMMIT")
	}
	res2 := c.SendBatch(ctx, &pbuf.b)
	for i := range stmts {
		if _, err := res2.Exec(); err != nil {
			_ = res2.Close()
			return 0, held, false, statementError(err, i, stmts)
		}
	}
	if err := res2.QueryRow().Scan(&resumed); err != nil {
		_ = res2.Close()
		return 0, held, false, followerError(statementError(err, len(stmts), stmts))
	}
	if _, err := res2.Exec(); err != nil {
		_ = res2.Close()
		return 0, held, false, err
	}
	if err := res2.Close(); err != nil {
		return 0, held, false, err
	}
	committed = true
	return n, held, resumed, nil
}

// lockedRead takes the projection's advisory lock for the transaction
// open on the connection, then reads the version of its tables (with
// versioned; nil when none is recorded) and up to limit events after its
// position, as readFollower does. The statements are sent together and
// answered together, which costs one round trip rather than three. They
// stay statements of their own, run one after the other, because a
// statement sees the database as it was when it began: the reads begin
// once the lock is held, and so see what the process that held it
// before recorded, the position and, after a rebuild, the version.
//
// An advisory lock rather than a row lock: a row lock would give the
// transaction an id before it reads, and hold back the events of
// transactions that started after it.
func lockedRead(ctx context.Context, conn *sql.Conn, projection string, limit int, versioned bool) (records []store.Record, txIDs []string, from place, held bool, version *store.ProjectionVersion, err error) {
	err = conn.Raw(func(dc any) error {
		c, ok := dc.(*stdlib.Conn)
		if !ok {
			return errors.New("postgres: the connection is not pgx's")
		}
		batch := &pgx.Batch{}
		batch.Queue(`SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection)
		if versioned {
			batch.Queue(projectionVersionSQL, projection)
		}
		batch.Queue(followerRead, limit, projection)
		results := c.Conn().SendBatch(ctx, batch)
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return err
		}
		if versioned {
			var v store.ProjectionVersion
			switch err := results.QueryRow().Scan(&v.Version, &v.Digest); {
			case err == nil:
				version = &v
			case !errors.Is(err, pgx.ErrNoRows):
				_ = results.Close()
				return err
			}
		}
		rows, err := results.Query()
		if err != nil {
			_ = results.Close()
			return err
		}
		records, txIDs, held, from, _, err = scanAfter(rows)
		rows.Close()
		if err != nil {
			_ = results.Close()
			return err
		}
		return results.Close()
	})
	return records, txIDs, from, held, version, err
}

// React implements store.Store. It holds the reactor's lease rather than a
// transaction, on a connection of its own: nothing is open while react
// runs, so a reaction of any length neither holds back other
// transactions' events nor runs into idle_in_transaction_session_timeout.
// The lease is an advisory lock of the session, which needs a connection
// that stays the same server session, as LISTEN does (a pooler in
// transaction mode, such as PgBouncer's, is not supported), or one of the
// store's Leases (WithLeases), under which react is passed no more
// events once the lease is lost. It spares another process the same
// reactions; what keeps them from being recorded twice is that the
// position moves only from the place they were read after, in the
// transaction of what they write, so the process that loses rolls its
// writes back.
//
// Whether the reactor is paused is read by the statements a round runs
// anyway: the one that asks whether there is an event to read, the one
// that reads them under the lease, and each one that records a position,
// after which react is passed no more events.
func (s *Store) React(ctx context.Context, reactor, partition string, limit int, react store.ReactFunc) (read, done int, held, paused bool, err error) {
	// As ahead does for a projection: one statement, outside a
	// transaction, which a paused reactor's round ends with too.
	has, held, paused, err := s.aheadReactor(ctx, reactor, partition)
	if err != nil || paused || !has {
		return 0, 0, held && !paused, paused, err
	}
	// As Advance's: the lease, the read, the reactions and what records
	// them are the round's.
	ctx, round := tracing.Advance(ctx, s.tracer, tracing.KindReactor, partition, time.Time{})
	defer func() { round.End(err) }()
	if s.leaser == nil {
		read, done, held, paused, err = s.reactLocked(ctx, round, reactor, partition, limit, react)
		return read, done, held, paused, err
	}
	err = s.withLease(ctx, partition, 0, func(conn *sql.Conn, lease coord.Lease) error {
		leased := lease != nil
		records, txIDs, from, h, p, err := readReactor(ctx, conn, reactor, partition, limit)
		if err != nil {
			return err
		}
		read, held, paused = len(records), h && !p, p
		round.Read(records, held)
		// react goes on through the events it is not done with, without
		// reading them again.
		for done < read {
			if leased && gone(lease.Lost()) {
				// Another process may hold the lease by now: the rest
				// are read again under it.
				return nil
			}
			n, write, rerr := react(ctx, records[done:])
			if n == 0 {
				return rerr
			}
			done += n
			// Reactors are not awaited, so their advancing is not
			// announced. With nothing else to write, the position needs no
			// transaction: it is one statement.
			txID, position := txIDs[done-1], records[done-1].Position
			// Recorded even when ctx ends, as the process stops: the
			// reactions are done.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
			to := place{txID, int64(position)}
			var p bool
			if write == nil {
				var resumed bool
				if leased {
					// The session holds no lock of the database, which
					// what waits for the reactor's lock in a transaction
					// (ReportFailure, SkipReaction) counts on: the
					// statement's own transaction takes it.
					resumed, p, err = setReactorLocked(rctx, conn, reactor, partition, from, txID, position)
				} else {
					resumed, p, err = setReactor(rctx, conn, reactor, partition, from, txID, position)
				}
				if err == nil {
					s.announce(ctx, followed(false, resumed)...)
				}
			} else {
				err = s.inConnTx(rctx, conn, func(tx *sql.Tx) error {
					if leased {
						// As setReactorLocked does.
						if _, err := tx.ExecContext(rctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, partition); err != nil {
							return err
						}
					}
					if err := write(rctx, tx); err != nil {
						return err
					}
					resumed, was, err := setReactor(rctx, tx, reactor, partition, from, txID, position)
					if err != nil {
						return err
					}
					p = was
					return s.later(rctx, tx, followed(false, resumed)...)
				})
			}
			cancel()
			if err != nil {
				done -= n
				if errors.Is(err, errLost) {
					// Another process recorded them meanwhile.
					return rerr
				}
				return err
			}
			from, paused = to, p
			if rerr != nil {
				return rerr
			}
			if paused {
				// Paused since the events were read: no more reactions
				// begin.
				return nil
			}
		}
		return nil
	})
	return read, done, held, paused, err
}

// reactLocked runs React under a session advisory lock on a single
// connection, using pgx directly to pipeline pg_advisory_lock +
// reactorRead in one round trip and, when finishing with no write
// callback, setReactor + pg_advisory_unlock in one round trip. When write
// is non-nil it runs in a transaction on the same connection so it never
// needs a second pool connection.
func (s *Store) reactLocked(ctx context.Context, round tracing.Round, reactor, partition string, limit int, react store.ReactFunc) (read, done int, held, paused bool, err error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return 0, 0, false, false, err
	}
	defer func() { _ = conn.Close() }()
	locked := false
	defer func() {
		if !locked {
			return
		}
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, uerr := conn.ExecContext(uctx, `SELECT pg_advisory_unlock(`+followerLock+`)`, partition); uerr != nil {
			discard(conn)
		}
	}()
	pbuf := getPipelineBuf()
	defer putPipelineBuf(pbuf)
	var records []store.Record
	var txIDs []string
	var from place
	var h bool
	// Round trip 1: acquire session advisory lock, then read events after
	// the lock is held.
	err = conn.Raw(func(dc any) error {
		sc, ok := dc.(*stdlib.Conn)
		if !ok {
			return errors.New("postgres: the connection is not pgx's")
		}
		c := sc.Conn()
		pbuf.args[0] = partition
		pbuf.qq[0] = pgx.QueuedQuery{SQL: `SELECT pg_advisory_lock(` + followerLock + `)`, Arguments: pbuf.args[0:1]}
		pbuf.ptrs[0] = &pbuf.qq[0]
		pbuf.args[1] = limit
		pbuf.args[2] = partition
		pbuf.args[3] = reactor
		pbuf.qq[1] = pgx.QueuedQuery{SQL: reactorRead, Arguments: pbuf.args[1:4]}
		pbuf.ptrs[1] = &pbuf.qq[1]
		pbuf.b.QueuedQueries = pbuf.ptrs[:2]
		results := c.SendBatch(ctx, &pbuf.b)
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			// Cancelled, it may have taken the lock all the same: close
			// the session so it does not go back to the pool locked.
			_ = c.Close(context.Background())
			return driver.ErrBadConn
		}
		locked = true
		rows, err := results.Query()
		if err != nil {
			_ = results.Close()
			return err
		}
		records, txIDs, h, from, _, err = scanAfter(rows, &paused)
		rows.Close()
		if err != nil {
			_ = results.Close()
			return err
		}
		return results.Close()
	})
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, driver.ErrBadConn) {
			return 0, 0, false, false, ctx.Err()
		}
		return 0, 0, false, false, err
	}
	read, held = len(records), h && !paused
	round.Read(records, held)
	for done < read {
		n, write, rerr := react(ctx, records[done:])
		if n == 0 {
			return read, done, held, paused, rerr
		}
		done += n
		txID, position := txIDs[done-1], records[done-1].Position
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
		to := place{txID, int64(position)}
		var p bool
		if write == nil {
			var recorded, resumed bool
			finish := done == read || rerr != nil
			err = conn.Raw(func(dc any) error {
				sc, ok := dc.(*stdlib.Conn)
				if !ok {
					return errors.New("postgres: the connection is not pgx's")
				}
				c := sc.Conn()
				if finish {
					pbuf.args[0] = partition
					pbuf.args[1] = txID
					pbuf.args[2] = int64(position)
					pbuf.args[3] = from.txID
					pbuf.args[4] = from.position
					pbuf.args[5] = reactor
					pbuf.qq[0] = pgx.QueuedQuery{SQL: setReactorSQL, Arguments: pbuf.args[0:6]}
					pbuf.ptrs[0] = &pbuf.qq[0]
					pbuf.args[6] = partition
					pbuf.qq[1] = pgx.QueuedQuery{SQL: `SELECT pg_advisory_unlock(` + followerLock + `)`, Arguments: pbuf.args[6:7]}
					pbuf.ptrs[1] = &pbuf.qq[1]
					pbuf.b.QueuedQueries = pbuf.ptrs[:2]
					res2 := c.SendBatch(rctx, &pbuf.b)
					serr := res2.QueryRow().Scan(&recorded, &resumed, &p)
					if serr == nil {
						if _, uerr := res2.Exec(); uerr == nil {
							locked = false
						}
					}
					if cerr := res2.Close(); serr == nil && cerr != nil {
						serr = cerr
					}
					return serr
				}
				return c.QueryRow(rctx, setReactorSQL, partition, txID, int64(position), from.txID, from.position, reactor).Scan(&recorded, &resumed, &p)
			})
			if err == nil && !recorded {
				err = errLost
			}
			if err == nil {
				s.announce(ctx, followed(false, resumed)...)
			}
		} else {
			err = s.inConnTx(rctx, conn, func(tx *sql.Tx) error {
				if err := write(rctx, tx); err != nil {
					return err
				}
				resumed, was, err := setReactor(rctx, tx, reactor, partition, from, txID, position)
				if err != nil {
					return err
				}
				p = was
				return s.later(rctx, tx, followed(false, resumed)...)
			})
		}
		cancel()
		if err != nil {
			done -= n
			if errors.Is(err, errLost) {
				return read, done, held, paused, rerr
			}
			return read, done, held, paused, err
		}
		from, paused = to, p
		if rerr != nil {
			return read, done, held, paused, rerr
		}
		if paused {
			return read, done, held, paused, nil
		}
	}
	return read, done, held, paused, nil
}

// RetryReaction implements store.Store. The lease spares another process
// retrying the same event the reaction; of two that react all the same,
// the one that finds the entry forgotten rolls its write back.
func (s *Store) RetryReaction(ctx context.Context, name string, position uint64, react store.RetryFunc) error {
	return s.withLease(ctx, name, relay.BriefWait, func(conn *sql.Conn, _ coord.Lease) error {
		var skipped bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM urdr_skipped WHERE name = $1 AND position = $2)`,
			name, int64(position)).Scan(&skipped); err != nil {
			return err
		}
		if !skipped {
			return store.ErrNotSkipped
		}
		var r store.Record
		err := scanRecord(conn.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = $1`, int64(position)), &r)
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
			res, err := tx.ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = $1 AND position = $2`, name, int64(position))
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil {
				return err
			} else if n == 0 {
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

// followerLease names the lease of a reactor, among the store's Leases.
func followerLease(name string) string { return "urdr:follower:" + name }

// withLease runs fn on a connection of its own while the process holds
// the named reactor's lease: one of the store's Leases when it has them,
// they answer and, with within not zero, give the lease within it (fn is
// then passed the lease), or else the advisory lock of the connection's
// session (withLock, with a nil lease).
func (s *Store) withLease(ctx context.Context, name string, within time.Duration, fn func(conn *sql.Conn, lease coord.Lease) error) error {
	if s.leaser != nil {
		lease, ok, err := s.leaser.Acquire(ctx, followerLease(name), within)
		if err != nil {
			return err
		}
		if ok {
			defer s.leaser.Release(ctx, followerLease(name), lease)
			conn, err := s.db.Conn(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close() }()
			return fn(conn, lease)
		}
	}
	return s.withLock(ctx, name, func(conn *sql.Conn) error { return fn(conn, nil) })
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

// withLock runs fn on a connection of its own holding the named
// projection's or reactor's lock for the session.
func (s *Store) withLock(ctx context.Context, name string, fn func(*sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(`+followerLock+`)`, name); err != nil {
		// Cancelled, it may have taken the lock all the same.
		discard(conn)
		return err
	}
	defer func() {
		// Bounded: on a connection that hangs, it would wait until the
		// system gives the connection up; discarded, the connection's
		// session ending releases the lock.
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(uctx, `SELECT pg_advisory_unlock(`+followerLock+`)`, name); err != nil {
			discard(conn)
		}
	}()
	return fn(conn)
}

// discard closes a connection that may still hold a session lock, so that
// it does not go back to the pool.
func discard(conn *sql.Conn) {
	_ = conn.Raw(func(dc any) error {
		if c, ok := dc.(*stdlib.Conn); ok {
			_ = c.Conn().Close(context.Background())
		}
		return driver.ErrBadConn
	})
}

// followerLock is the SQL naming the advisory lock of the projection or
// reactor named by $1.
const followerLock = `hashtextextended('urdr:projection:' || $1, 0)`

// reactorLock is the SQL naming the advisory lock of the reactor named by
// $1, whatever its partitions: what the transactions that must not
// overlap for a reactor take turns on, the ones that seed it (Seed,
// SeedNew), the one that pauses it (Pause), and, sharing it with each
// other, the ones that record a failure of one of its partitions
// (ReportFailure) or skip the event one fails on (SkipReaction). The two
// that share it take it after the partition's lock and before they read
// or write a row; Seed and Pause take no partition's lock, so none of
// them waits for another in a circle.
const reactorLock = `hashtextextended('urdr:reactor:' || $1, 0)`

// aheadSQL and aheadReactorSQL check whether there is an event to read
// after a projection's or reactor partition's position with a single
// Index Only Scan (LIMIT 1) on urdr_events_order: the first event after
// the position is either absent (ready IS NULL -> neither has nor held),
// below the snapshot horizon (ready = true -> has), or at/above the
// horizon (ready = false -> held, since every event after it is also at
// or above the horizon).
const (
	aheadSQL = `
		SELECT e.tx_id < pg_snapshot_xmin(pg_current_snapshot())
		FROM (SELECT) AS one
		LEFT JOIN urdr_projections p ON p.name = $1
		LEFT JOIN LATERAL (
			SELECT e.tx_id FROM urdr_events e
			WHERE (e.tx_id, e.position) > (coalesce(p.tx_id, '0'::xid8), coalesce(p.position, 0))
			ORDER BY e.tx_id, e.position
			LIMIT 1
		) e ON true`
	aheadReactorSQL = `
		SELECT r.name IS NOT NULL, e.tx_id < pg_snapshot_xmin(pg_current_snapshot())
		FROM (SELECT) AS one
		LEFT JOIN urdr_projections p ON p.name = $1
		LEFT JOIN urdr_paused r ON r.name = $2
		LEFT JOIN LATERAL (
			SELECT e.tx_id FROM urdr_events e
			WHERE r.name IS NULL AND (e.tx_id, e.position) > (coalesce(p.tx_id, '0'::xid8), coalesce(p.position, 0))
			ORDER BY e.tx_id, e.position
			LIMIT 1
		) e ON true`
)

// ahead reports whether there is an event to read after the projection's
// position, and whether events are held back, in one index-only statement
// outside a transaction: a follower is woken by every commit and often has
// nothing to read, which then costs neither a transaction nor its lock.
func (s *Store) ahead(ctx context.Context, name string) (has, held bool, err error) {
	var ready pgtype.Bool
	if err = s.pool.QueryRow(ctx, aheadSQL, name).Scan(&ready); err != nil {
		return false, false, err
	}
	if !ready.Valid {
		return false, false, nil
	}
	return ready.Bool, !ready.Bool, nil
}

// aheadReactor is ahead for a reactor's partition, also reporting whether
// the reactor is paused.
func (s *Store) aheadReactor(ctx context.Context, reactor, partition string) (has, held, paused bool, err error) {
	var ready pgtype.Bool
	if err = s.pool.QueryRow(ctx, aheadReactorSQL, partition, reactor).Scan(&paused, &ready); err != nil {
		return false, false, false, err
	}
	if paused || !ready.Valid {
		return false, false, paused, nil
	}
	return ready.Bool, !ready.Bool, false, nil
}

// readReactor is readFollower for a reactor's partition, in a statement
// that also tells whether the reactor is paused: it then reads no event.
func readReactor(ctx context.Context, q querier, reactor, partition string, limit int) (records []store.Record, txIDs []string, from place, held, paused bool, err error) {
	rows, err := q.QueryContext(ctx, reactorRead, limit, partition, reactor)
	if err != nil {
		return nil, nil, place{}, false, false, err
	}
	defer func() { _ = rows.Close() }()
	records, txIDs, held, from, _, err = scanAfter(rows, &paused)
	return records, txIDs, from, held, paused, err
}

// setFollower records a projection's or reactor's position, only if it is
// still at the place its events were read after (errLost otherwise),
// forgetting its failure unless the event it failed on is still ahead,
// and reports whether that failure had stopped it, for NoticeResumed to
// tell the processes stopped on it to go on. It is one statement, so it
// needs no transaction of its own.
func setFollower(ctx context.Context, q querier, name string, from place, txID string, position uint64) (bool, error) {
	var recorded, resumed bool
	err := q.QueryRowContext(ctx, setFollowerSQL, name, txID, int64(position), from.txID, from.position).Scan(&recorded, &resumed)
	if err != nil {
		return false, err
	}
	if !recorded {
		return false, errLost
	}
	return resumed, nil
}

// setFollowerSQL is setFollower's statement: the name, the place to
// record ($2, $3) and the place it must be at ($4, $5).
const setFollowerSQL = `
	WITH moved AS (
		UPDATE urdr_projections SET tx_id = $2::xid8, position = $3
		WHERE name = $1 AND (tx_id, position) = ($4::xid8, $5::bigint)
		RETURNING 1
	), made AS (
		-- No position recorded yet is the beginning.
		INSERT INTO urdr_projections (name, tx_id, position)
		SELECT $1, $2::xid8, $3 WHERE ($4::xid8, $5::bigint) = ('0'::xid8, 0::bigint)
		ON CONFLICT (name) DO NOTHING
		RETURNING 1
	), recorded AS (
		SELECT FROM moved UNION ALL SELECT FROM made
	), passed AS (
		DELETE FROM urdr_failures f WHERE f.name = $1 AND EXISTS (SELECT FROM recorded) AND NOT EXISTS (
			SELECT FROM urdr_events e WHERE e.position = f.position AND (e.tx_id, e.position) > ($2::xid8, $3))
		RETURNING stopped
	)
	SELECT EXISTS (SELECT FROM recorded), EXISTS (SELECT FROM passed WHERE stopped)`

// setReactorSQL is setFollowerSQL for a reactor's partition, which also
// tells whether its reactor ($6) is paused: the statement that records a
// position is where a reactor in the middle of its events learns of a
// pause, at no statement of its own.
const setReactorSQL = setFollowerSQL + `, EXISTS (SELECT FROM urdr_paused WHERE name = $6)`

// setReactor is setFollower for a reactor's partition: it also reports
// whether the reactor is paused.
func setReactor(ctx context.Context, q querier, reactor, partition string, from place, txID string, position uint64) (resumed, paused bool, err error) {
	var recorded bool
	err = q.QueryRowContext(ctx, setReactorSQL, partition, txID, int64(position), from.txID, from.position, reactor).Scan(&recorded, &resumed, &paused)
	if err != nil {
		return false, false, err
	}
	if !recorded {
		return false, false, errLost
	}
	return resumed, paused, nil
}

// setReactorLocked is setReactor in a transaction of its own that has
// taken the follower's advisory lock first, as a reactor under one of the
// store's Leases records with nothing else to write. The two statements
// are sent together and answered together, in the transaction PostgreSQL
// gives what arrives so, which costs one round trip, as setFollower
// does, rather than the four of BEGIN, the lock, the statement and
// COMMIT. The lock is a statement of its own because a statement sees the
// database as it was when it began: taken inside setReactor's, the lock
// would be waited for with the failure that its holder (ReportFailure)
// then records not to be seen, and left behind.
func setReactorLocked(ctx context.Context, conn *sql.Conn, reactor, partition string, from place, txID string, position uint64) (resumed, paused bool, err error) {
	var recorded bool
	err = conn.Raw(func(dc any) error {
		c, ok := dc.(*stdlib.Conn)
		if !ok {
			return errors.New("postgres: the connection is not pgx's")
		}
		batch := &pgx.Batch{}
		batch.Queue(`SELECT pg_advisory_xact_lock(`+followerLock+`)`, partition)
		batch.Queue(setReactorSQL, partition, txID, int64(position), from.txID, from.position, reactor)
		results := c.Conn().SendBatch(ctx, batch)
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return err
		}
		if err := results.QueryRow().Scan(&recorded, &resumed, &paused); err != nil {
			_ = results.Close()
			return err
		}
		return results.Close()
	})
	if err != nil {
		return false, false, err
	}
	if !recorded {
		return false, false, errLost
	}
	return resumed, paused, nil
}

// notFailingIfLost is store.ErrNotFailing for errLost: the follower moved
// while its failure was being skipped, so it no longer fails on the event.
func notFailingIfLost(err error) error {
	if errors.Is(err, errLost) {
		return store.ErrNotFailing
	}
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Deleted first: a concurrent retry waits here, then finds nothing.
		res, err := tx.ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = $1 AND position = $2`, name, int64(position))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotSkipped
		}
		var r store.Record
		err = scanRecord(tx.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = $1`, int64(position)), &r)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // its stream was deleted: nothing is left to apply
		}
		if err != nil {
			return err
		}
		return apply(ctx, tx, r)
	})
}

// SkipFailed implements store.Store.
func (s *Store) SkipFailed(ctx context.Context, projection string, position uint64, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		var at uint64
		var reason string
		err := tx.QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = $1`, projection).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		// The event must be the next one, below the horizon as readFollower
		// reads, so that no transaction still running can commit an event
		// before it.
		var txID string
		var from place
		err = tx.QueryRowContext(ctx, `
			SELECT e.tx_id::text, p.tx_id::text, p.position FROM urdr_events e,
			     (SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			             coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position) p
			WHERE e.position = $2 AND (e.tx_id, e.position) > (p.tx_id, p.position)
			AND e.tx_id < pg_snapshot_xmin(pg_current_snapshot()) AND NOT EXISTS (
				SELECT FROM urdr_events o
				WHERE (o.tx_id, o.position) > (p.tx_id, p.position) AND (o.tx_id, o.position) < (e.tx_id, e.position))`,
			projection, int64(at)).Scan(&txID, &from.txID, &from.position)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, projection, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestSkipFailed, projection, at, actor); err != nil {
			return err
		}
		if _, err := setFollower(ctx, tx, projection, from, txID, at); err != nil {
			return notFailingIfLost(err)
		}
		return s.later(ctx, tx, coord.NoticeAdvanced, coord.NoticeResumed)
	})
}

// SkipReaction implements store.Store. Like ReportFailure it takes the
// partition's lock and then shares the reactor's, which Pause and Seed
// take alone: of a skip and a pause, the skip is recorded before the
// pause commits, or it finds the failure forgotten.
func (s *Store) SkipReaction(ctx context.Context, reactor, partition string, position uint64, actor string) error {
	if s.leaser != nil {
		// Waits for a reaction in progress under the store's Leases, as
		// the transaction's lock does for one under the session's; for a
		// while only, since a busy reactor may not leave its lease free
		// for long enough to take. The position is recorded
		// compare-and-set either way.
		lease, ok, err := s.leaser.Acquire(ctx, followerLease(partition), relay.BriefWait)
		if err != nil {
			return err
		}
		if ok {
			defer s.leaser.Release(ctx, followerLease(partition), lease)
		}
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Waits for a reaction in progress (React holds the lock while it
		// reacts), which may pass the event.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, partition); err != nil {
			return err
		}
		// Then shares the reactor's lock, in ReportFailure's order and
		// for its reason: the failure is read by a statement that began
		// once the lock was had, so a Pause or a Seed that forgot it
		// has committed and it is not found, and one that comes later
		// waits until the skip and the position are recorded.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(`+reactorLock+`)`, reactor); err != nil {
			return err
		}
		var at uint64
		var reason string
		err := tx.QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = $1`, partition).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		// The partition read the event to fail on it, so every event before
		// it is committed; those it has not recorded are other partitions'.
		var txID string
		var from place
		err = tx.QueryRowContext(ctx, `
			SELECT e.tx_id::text, p.tx_id::text, p.position FROM urdr_events e,
			     (SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			             coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position) p
			WHERE e.position = $2 AND (e.tx_id, e.position) > (p.tx_id, p.position)`,
			partition, int64(at)).Scan(&txID, &from.txID, &from.position)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, reactor, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestSkipFailed, partition, at, actor); err != nil {
			return err
		}
		if _, err := setFollower(ctx, tx, partition, from, txID, at); err != nil {
			return notFailingIfLost(err)
		}
		return s.later(ctx, tx, coord.NoticeResumed)
	})
}

// Reached implements store.Store.
func (s *Store) Reached(ctx context.Context, projection string, position uint64) (bool, error) {
	var reached *bool
	err := s.pool.QueryRow(ctx, `
		SELECT (p.tx_id, p.position) >= (e.tx_id, e.position)
		FROM (SELECT tx_id, position FROM urdr_events WHERE position = $2
		      UNION ALL SELECT tx_id, position FROM urdr_gone WHERE position = $2) e
		LEFT JOIN urdr_projections p ON p.name = $1`, projection, int64(position)).Scan(&reached)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, store.ErrUnknownPosition
	}
	return reached != nil && *reached, err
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+reactorLock+`)`, reactor); err != nil {
			return err
		}
		var before []string
		var data []byte
		err := tx.QueryRowContext(ctx, `SELECT to_json(partitions) FROM urdr_reactors WHERE name = $1`, reactor).Scan(&data)
		if err == nil {
			err = json.Unmarshal(data, &before)
		}
		// fresh is whether nothing is recorded for the reactor.
		fresh := false
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Recorded before reactors' names were: every earlier name.
			rows, err := tx.QueryContext(ctx, `
				SELECT name FROM urdr_projections
				WHERE name = $1 OR left(name, length($1) + 1) = $1 || '#'`, reactor)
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
		if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_failures WHERE name = ANY ($1::text[])`, before); err != nil {
			return err
		}
		// A current name goes on from the earliest of the names before,
		// unless it is already further on (a stale position, from when the
		// reactor last had these names, is moved up).
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO urdr_projections (name, tx_id, position)
			SELECT c.name, e.tx_id, e.position FROM unnest($2::text[]) AS c(name)
			CROSS JOIN (SELECT tx_id, position FROM urdr_projections WHERE name = ANY ($1::text[])
			            ORDER BY tx_id, position LIMIT 1) e
			ON CONFLICT (name) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position
			WHERE (urdr_projections.tx_id, urdr_projections.position) < (excluded.tx_id, excluded.position)`,
			before, current); err != nil {
			return err
		}
		if fresh && newEventsOnly {
			// The last event a reader would read now: the last in
			// (tx_id, position) order below the horizon, as readAfter
			// reads. Every event of a transaction below the horizon that
			// committed is seen here and is at or before it; an event of
			// any other transaction is after it, whatever its position.
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO urdr_projections (name, tx_id, position)
				SELECT c.name, e.tx_id, e.position FROM unnest($1::text[]) AS c(name)
				CROSS JOIN (SELECT tx_id, position FROM urdr_events
				            WHERE tx_id < pg_snapshot_xmin(pg_current_snapshot())
				            ORDER BY tx_id DESC, position DESC LIMIT 1) e
				ON CONFLICT (name) DO NOTHING`, current); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO urdr_reactors (name, partitions) VALUES ($1, $2)
			ON CONFLICT (name) DO UPDATE SET partitions = excluded.partitions`, reactor, current)
		return err
	})
}

// Progress implements store.Store.
func (s *Store) Progress(ctx context.Context, name string) (store.Progress, error) {
	var p store.Progress
	var oldest sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		WITH p AS (
			SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			       coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position
		)
		SELECT p.position, count(e.position), min(e.recorded_at)
		FROM p LEFT JOIN urdr_events e ON (e.tx_id, e.position) > (p.tx_id, p.position)
		GROUP BY p.position`, name).Scan(&p.Position, &p.Behind, &oldest)
	p.Oldest = oldest.Time
	return p, err
}

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_skipped (name, position, error) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		name, int64(position), reason)
	return err
}

// Skipped implements store.Store.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT position, error, recorded_at FROM urdr_skipped WHERE name = $1 ORDER BY position`, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var skipped []store.Skipped
	for rows.Next() {
		var sk store.Skipped
		if err := rows.Scan(&sk.Position, &sk.Error, &sk.RecordedAt); err != nil {
			return nil, err
		}
		skipped = append(skipped, sk)
	}
	return skipped, rows.Err()
}

// failureColumns are the columns scanFailure reads, in its order.
const failureColumns = `name, position, error, stopped, since, updated_at`

func scanFailure(row interface{ Scan(...any) error }, f *store.Failure) error {
	return row.Scan(&f.Name, &f.Position, &f.Error, &f.Stopped, &f.Since, &f.UpdatedAt)
}

// ReportFailure implements store.Store. It takes the follower's lock, so
// that it sees the position of a process that passed the event meanwhile.
// For a reactor's partition it then shares the reactor's lock, which
// Pause takes alone: it sees a pause that committed, and a pause that
// comes after it sees the failure, and forgets it. The reactor's lock is
// taken after the partition's, which a reaction in progress in another
// process holds, so that a Pause does not wait for that reaction behind
// this transaction.
func (s *Store) ReportFailure(ctx context.Context, reactor string, f store.Failure) (store.Failure, bool, error) {
	var out store.Failure
	var paused bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		out, paused = store.Failure{}, false
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, f.Name); err != nil {
			return err
		}
		if reactor != "" {
			// Statements of their own: one sees the database as it was
			// when it began, so a pause that the lock waited for is seen
			// only by the statement after it.
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(`+reactorLock+`)`, reactor); err != nil {
				return err
			}
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM urdr_paused WHERE name = $1)`, reactor).Scan(&paused); err != nil || paused {
				return err
			}
		}
		// Only for an event still ahead, and for a stop, the next one read:
		// below the horizon, so that no transaction still running can
		// commit an event before it.
		err := scanFailure(tx.QueryRowContext(ctx, `
			INSERT INTO urdr_failures (name, position, error, stopped)
			SELECT $1, $2::bigint, $3, $4
			FROM (SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			             coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position) p
			WHERE $2::bigint = 0 OR EXISTS (
				SELECT FROM urdr_events e WHERE e.position = $2::bigint AND (e.tx_id, e.position) > (p.tx_id, p.position)
				AND (NOT $4 OR e.tx_id < pg_snapshot_xmin(pg_current_snapshot()) AND NOT EXISTS (
					SELECT FROM urdr_events o
					WHERE (o.tx_id, o.position) > (p.tx_id, p.position) AND (o.tx_id, o.position) < (e.tx_id, e.position))))
			ON CONFLICT (name) DO UPDATE SET
				since = CASE WHEN urdr_failures.position = excluded.position THEN urdr_failures.since ELSE now() END,
				position = excluded.position, error = excluded.error, stopped = excluded.stopped, updated_at = now()
			WHERE excluded.stopped OR NOT urdr_failures.stopped
			RETURNING `+failureColumns, f.Name, int64(f.Position), f.Error, f.Stopped), &out)
		if errors.Is(err, sql.ErrNoRows) {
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
	rows, err := s.db.QueryContext(ctx, `SELECT `+failureColumns+` FROM urdr_failures ORDER BY name`)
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
		err := tx.QueryRowContext(ctx, `DELETE FROM urdr_failures WHERE name = $1 AND stopped RETURNING position`, projection).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestResume, projection, uint64(at), actor); err != nil {
			return err
		}
		return s.later(ctx, tx, coord.NoticeResumed)
	})
}

// partitionsOf is the SQL that tells whether a row's name is one the
// reactor named by $1 records under: its own, or one of its partitions'.
const partitionsOf = `(name = $1 OR left(name, length($1) + 1) = $1 || '#')`

// Pause implements store.Store. It takes the reactor's lock, which
// ReportFailure shares for one of its partitions, so that no failure of
// theirs is recorded as it forgets them.
func (s *Store) Pause(ctx context.Context, reactor, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+reactorLock+`)`, reactor); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO urdr_paused (name) VALUES ($1) ON CONFLICT DO NOTHING`, reactor)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrPaused
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_failures WHERE `+partitionsOf, reactor); err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestPause, reactor, 0, actor); err != nil {
			return err
		}
		return s.later(ctx, tx, coord.NoticeResumed)
	})
}

// Unpause implements store.Store.
func (s *Store) Unpause(ctx context.Context, reactor, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM urdr_paused WHERE name = $1`, reactor)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotPaused
		}
		if err := recordDone(ctx, tx, store.RequestResume, reactor, 0, actor); err != nil {
			return err
		}
		return s.later(ctx, tx, coord.NoticeResumed)
	})
}

// Paused implements store.Store.
func (s *Store) Paused(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name FROM urdr_paused ORDER BY name COLLATE "C"`)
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
