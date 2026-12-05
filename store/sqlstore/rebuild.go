package sqlstore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Where DDL commits its transaction (a Rebuilder), a projection's tables
// that reset drops and creates are built in a shadow schema, on a
// connection whose default schema it is, so that reset's and the
// handlers' statements, which name the tables without a schema, write
// there. Then, on the connection that holds the session lock of the
// projection's rebuilds:
//
//  1. a row of urdr_rebuilds records what is to change with the tables:
//     the version to record, and whether the projection starts over.
//     From then on the projection does not advance; the transactions
//     that were advancing it are waited for (awaitFollower), so that none
//     of them writes into the new tables what the projection then reads
//     again;
//  2. the shadow's tables take the place of the old ones in one atomic
//     statement (Shadow.Swap), which also leaves a mark that it happened;
//  3. a transaction makes the changes the row records and deletes it.
//
// The row is only ever deleted by a session that holds the lock, after
// looking for the mark: a swap that failed for its caller may have
// happened all the same. Since the session that swaps is the one that
// holds the lock, whoever else takes the lock knows that no swap is in
// progress, and that none begun earlier can still happen.
//
// A process that stops between 2 and 3 leaves the row: whoever finds it,
// and can take the session lock, makes its changes if the mark is there,
// and deletes it. A projection with such a row does not advance until
// then.
//
// The session that holds the lock is one the database ends when its
// client goes silent (Dialect.Guard), so that a process that went away
// without its connection being closed does not keep the projection from
// being rebuilt, or from advancing, for as long as the server takes to
// notice. The rebuild therefore keeps the connection in use while it
// works on another one (keepAlive).

// errRebuilding is a projection's new tables waiting to be put in place.
var errRebuilding = errors.New("sqlstore: the projection's tables are being rebuilt")

// rebuildLock names the session lock of a projection's rebuilds.
func rebuildLock(projection string) string { return "urdr:rebuild:" + projection }

// shadowState is what the store keeps of a transaction in a shadow.
type shadowState struct {
	// main reads urdr's tables: the transaction holding appends back, or
	// the database.
	main Querier
	// version is what SetProjectionVersion was given, which is recorded
	// when the tables are put in place.
	version *store.ProjectionVersion
}

// Reset implements store.Store.
func (s *Store) Reset(ctx context.Context, projection string, tables []string, reset func(context.Context, *sql.Tx) error) error {
	if rb, ok := s.d.(Rebuilder); ok && len(tables) > 0 {
		return s.rebuildShadow(ctx, rb, projection, tables, reset, s.db, nil)
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := s.lockFollower(ctx, tx, projection); err != nil {
			return err
		}
		if err := reset(ctx, tx); err != nil {
			return err
		}
		if err := s.forget(ctx, tx, projection); err != nil {
			return err
		}
		if err := s.resumes(ctx, tx); err != nil {
			return err
		}
		s.later(tx, coord.NoticeEvents, coord.NoticeResumed)
		return nil
	})
}

// forget deletes the projection's place, the events it skipped and its
// failure.
func (s *Store) forget(ctx context.Context, q Querier, projection string) error {
	for _, stmt := range []string{`DELETE FROM urdr_projections WHERE name = ?`, `DELETE FROM urdr_skipped WHERE name = ?`,
		`DELETE FROM urdr_failures WHERE name = ?`} {
		if _, err := s.exec(ctx, q, stmt, projection); err != nil {
			return err
		}
	}
	return nil
}

// replayBatch is how many events Replay reads at a time.
const replayBatch = 1000

// Replay implements store.Store. It holds appends back with the barrier,
// which makes the processes replaying take turns too.
func (s *Store) Replay(ctx context.Context, projection string, types, tables []string, reset func(context.Context, *sql.Tx) error, apply func(context.Context, *sql.Tx, []store.Record) error) error {
	rb, shadowed := s.d.(Rebuilder)
	shadowed = shadowed && len(tables) > 0
	replay := func(read Querier, tx *sql.Tx) error {
		if len(types) == 0 {
			return nil
		}
		var seq int64
		for {
			rows, err := s.query(ctx, read, `
				SELECT seq, `+recordColumns+` FROM urdr_events
				WHERE seq > ? AND stream_type IN (`+placeholders(len(types))+`) ORDER BY seq LIMIT ?`,
				append(append([]any{seq}, anys(types)...), replayBatch)...)
			if err != nil {
				return err
			}
			var records []store.Record
			sc := newRecordScanner(&seq)
			for rows.Next() {
				if err := sc.scan(rows); err != nil {
					_ = rows.Close()
					return err
				}
				records = append(records, sc.rec)
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return err
			}
			if len(records) == 0 {
				return nil
			}
			if err := apply(ctx, tx, records); err != nil {
				return err
			}
		}
	}
	if shadowed {
		// The lock first: a process waiting for another's rebuild does
		// not hold appends back meanwhile.
		return s.withGuardedLock(ctx, rebuildLock(projection), func(lock *sql.Conn) error {
			// The lock's connection is idle while the transactions that
			// append are waited for.
			alive := sync.OnceFunc(keepAlive(ctx, lock))
			defer alive()
			return s.gated(ctx, func(tx *sql.Tx) error {
				alive()
				return s.buildShadow(ctx, rb, lock, projection, tables, reset, tx, func(shadow *sql.Tx) error { return replay(tx, shadow) })
			})
		})
	}
	return s.gated(ctx, func(tx *sql.Tx) error {
		if err := reset(ctx, tx); err != nil {
			return err
		}
		return replay(tx, tx)
	})
}

// rebuildShadow builds the projection's tables in a shadow and puts them
// in place, with the projection starting over.
func (s *Store) rebuildShadow(ctx context.Context, rb Rebuilder, projection string, tables []string, reset func(context.Context, *sql.Tx) error, main Querier, fill func(*sql.Tx) error) error {
	return s.withGuardedLock(ctx, rebuildLock(projection), func(lock *sql.Conn) error {
		return s.buildShadow(ctx, rb, lock, projection, tables, reset, main, fill)
	})
}

// lockKeepAlive is how often the connection that holds the session lock
// of a projection's rebuilds is used while the tables are built
// elsewhere, so that neither the server (the session is guarded, see
// guardAfter) nor a proxy closes it for being idle, which would release
// the lock.
const lockKeepAlive = 2 * time.Second

// settleTimeout bounds finding out what became of a swap whose
// connection failed. lockStep bounds recording, on the lock's
// connection, that the tables are built, and followerWait the wait for
// the transactions that are advancing the projection.
const (
	settleTimeout = time.Minute
	lockStep      = 10 * time.Second
	followerWait  = 2 * time.Minute
)

// keepAlive uses the connection every lockKeepAlive until the function
// it returns is called, which waits for the last use to end. Nothing
// else uses the connection meanwhile.
func keepAlive(ctx context.Context, conn *sql.Conn) (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTicker(lockKeepAlive)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				// A connection that fails is found out when it is used
				// next, for the row of urdr_rebuilds.
				pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_ = conn.PingContext(pctx)
				cancel()
			}
		}
	})
	return func() {
		close(done)
		wg.Wait()
	}
}

// buildShadow runs reset, and fill when it is not nil, in a shadow, and
// puts the shadow's tables in place of the projection's. The connection
// lock holds the session lock of the projection's rebuilds. Without fill
// the projection starts over from the first event.
func (s *Store) buildShadow(ctx context.Context, rb Rebuilder, lock *sql.Conn, projection string, tables []string, reset func(context.Context, *sql.Tx) error, main Querier, fill func(*sql.Tx) error) error {
	// What an earlier rebuild, whose process stopped, left to do.
	if _, err := s.finish(ctx, rb, lock, projection, ""); err != nil {
		return err
	}
	// The lock's connection is idle from here until the tables are
	// built: while a connection is waited for, the shadows earlier
	// rebuilds left are dropped, and reset and fill run. It is stopped
	// whichever way that ends, a panic of theirs included.
	alive := sync.OnceFunc(keepAlive(ctx, lock))
	defer alive()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	// Its default schema is the shadow from here on.
	defer func() {
		discard(conn)
		_ = conn.Close()
	}()
	shadow, err := rb.Shadow(ctx, conn, projection)
	if err != nil {
		return err
	}
	defer func() {
		// The shadow is this rebuild's alone, so dropping it needs no
		// lock; the one held, if it still is, is kept meanwhile.
		alive()
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		defer keepAlive(cctx, lock)()
		_ = shadow.Close(cctx)
	}()
	st := &txState{shadow: &shadowState{main: main}}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	err = s.run(ctx, tx, st, func(tx *sql.Tx) error {
		if err := reset(ctx, tx); err != nil {
			return err
		}
		// reset's DDL committed the transaction: what the handlers write
		// is one transaction again.
		if err := shadow.Resume(ctx, tx); err != nil {
			return err
		}
		if fill == nil {
			return nil
		}
		return fill(tx)
	})
	alive()
	if err != nil {
		return err
	}
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	token := hex.EncodeToString(b)
	v := st.shadow.version
	if v == nil {
		v = &store.ProjectionVersion{}
	}
	// On the lock's connection, as everything from here on: a session
	// that ended, and so lost the lock to another process, records
	// nothing and swaps nothing. Each step is bounded, so that a
	// connection that hangs fails the rebuild rather than keep it.
	record := func() error {
		rctx, cancel := context.WithTimeout(ctx, lockStep)
		defer cancel()
		if err := lock.PingContext(rctx); err != nil {
			return fmt.Errorf("sqlstore: the connection holding the lock of %s's rebuilds failed: %w", projection, err)
		}
		_, err := s.exec(rctx, lock, `INSERT INTO urdr_rebuilds (name, token, starts_over, versioned, version, digest) VALUES (?, ?, ?, ?, ?, ?)`,
			projection, token, fill == nil, st.shadow.version != nil, v.Version, v.Digest)
		return err
	}
	if err := record(); err != nil {
		return err
	}
	actx, cancel := context.WithTimeout(ctx, followerWait)
	swapErr := s.awaitFollower(actx, lock, projection)
	cancel()
	if swapErr == nil {
		swapErr = shadow.Swap(ctx, lock, tables, token)
	}
	// Whatever Swap returned, the mark tells whether the tables are in
	// place, and the row's changes are made, or not, by that.
	swapped, err := s.settle(context.WithoutCancel(ctx), rb, lock, projection, token)
	switch {
	case swapped:
		return nil
	case swapErr == nil && err == nil:
		return errors.New("sqlstore: the projection's tables were not put in place")
	}
	return errors.Join(swapErr, err)
}

// awaitFollower waits for the transactions that hold the projection's
// row, which are advancing it: they began before the projection's row of
// urdr_rebuilds was there, and write into the tables in place now. Those
// that lock the row afterwards find the row of urdr_rebuilds
// (lockFollower).
func (s *Store) awaitFollower(ctx context.Context, conn *sql.Conn, projection string) error {
	return s.inConnTx(ctx, conn, func(tx *sql.Tx) error {
		_, _, made, err := s.lockPlace(ctx, tx, projection, false)
		if err != nil || !made {
			return err
		}
		// A projection that is not advanced has no place: leave none.
		_, err = s.exec(ctx, tx, `DELETE FROM urdr_projections WHERE name = ? AND seq = 0`, projection)
		return err
	})
}

// settle finishes the rebuild whose swap, with the token, was tried on
// the connection, which held the session lock of the projection's
// rebuilds, and reports whether its tables are in place and the changes
// that come with them made. When the connection has failed, it takes the
// lock again on another one, which waits for the session of the first to
// end, and with it for a swap that is still running there. When it
// cannot, the row of urdr_rebuilds stays for the next process that looks
// (resolve), unless one already has: then the mark tells what it found.
func (s *Store) settle(ctx context.Context, rb Rebuilder, lock *sql.Conn, projection, token string) (swapped bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, settleTimeout)
	defer cancel()
	if swapped, err = s.settleLocked(ctx, rb, lock, projection, token); err == nil {
		return swapped, nil
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if done, cerr := s.finished(cctx, rb, token); cerr == nil && done {
		return true, nil
	}
	return false, err
}

func (s *Store) settleLocked(ctx context.Context, rb Rebuilder, lock *sql.Conn, projection, token string) (swapped bool, err error) {
	for range 3 {
		if swapped, err = s.finish(ctx, rb, lock, projection, token); err == nil {
			return swapped, nil
		}
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		perr := lock.PingContext(pctx)
		cancel()
		if perr != nil {
			// The session is gone, or will be: the lock is taken again.
			discard(lock)
			err = s.withGuardedLock(ctx, rebuildLock(projection), func(conn *sql.Conn) error {
				var err error
				swapped, err = s.finish(ctx, rb, conn, projection, token)
				return err
			})
			return swapped, err
		}
		// The transaction failed on a connection that works: again.
		select {
		case <-ctx.Done():
			return false, err
		case <-time.After(100 * time.Millisecond):
		}
	}
	return false, err
}

// finished reports whether the rebuild that swapped with the token was
// finished with its tables in place: its row of urdr_rebuilds, which
// only a session holding the lock deletes, after any swap, is gone, and
// the mark of the swap is there. It needs no lock, and removes the mark.
func (s *Store) finished(ctx context.Context, rb Rebuilder, token string) (bool, error) {
	var n int
	if err := s.row(ctx, s.db, `SELECT count(*) FROM urdr_rebuilds WHERE token = ?`, token).Scan(&n); err != nil || n > 0 {
		return false, err
	}
	swapped, err := rb.Swapped(ctx, s.db, token)
	if err != nil || !swapped {
		return false, err
	}
	s.forgetSwap(ctx, rb, s.db, token)
	return true, nil
}

// forgetSwap removes the mark of a swap whose changes are made. One it
// cannot remove tells nothing any more, and goes with the next Migrate.
func (s *Store) forgetSwap(ctx context.Context, rb Rebuilder, q Querier, token string) {
	if err := rb.Forget(ctx, q, token); err != nil {
		slog.DebugContext(ctx, "urdr: removing the mark of a rebuild's swap failed; Migrate removes it", "err", err)
	}
}

// sweep removes the marks of the swaps whose changes are made, which a
// rebuild leaves when the database fails as it removes its own.
func (s *Store) sweep(ctx context.Context, q Querier) error {
	rb, ok := s.d.(Rebuilder)
	if !ok {
		return nil
	}
	tokens, err := rb.Swaps(ctx, q)
	if err != nil || len(tokens) == 0 {
		return err
	}
	// Read after the marks: a rebuild's row is there from before its
	// mark until its changes are made, so a mark found without one is of
	// a rebuild that is finished.
	rows, err := s.query(ctx, q, `SELECT token FROM urdr_rebuilds`)
	if err != nil {
		return err
	}
	pending := map[string]bool{}
	for rows.Next() {
		var token string
		if err := rows.Scan(&token); err != nil {
			_ = rows.Close()
			return err
		}
		pending[token] = true
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, token := range tokens {
		if !pending[token] {
			if err := rb.Forget(ctx, q, token); err != nil {
				return err
			}
		}
	}
	return nil
}

// finish makes the changes the projection's row of urdr_rebuilds records,
// if its tables were put in place, and deletes the row. The connection
// holds the session lock of the projection's rebuilds, so no rebuild of
// it is in progress, and no swap can still happen. It reports whether
// the tables are in place: those of the row, or, when a token is given,
// those of the swap with it, whose row may be gone already, deleted by a
// transaction of this rebuild that committed without the answer getting
// here. Then the mark still tells.
func (s *Store) finish(ctx context.Context, rb Rebuilder, lock *sql.Conn, projection, token string) (bool, error) {
	// forget is the token of the mark to remove.
	var forget string
	var swapped bool
	err := s.inConnTx(ctx, lock, func(tx *sql.Tx) error {
		forget, swapped = "", false
		var found string
		var restart, versioned bool
		var v store.ProjectionVersion
		err := s.row(ctx, tx, `SELECT token, starts_over, versioned, version, digest FROM urdr_rebuilds WHERE name = ? FOR UPDATE`, projection).
			Scan(&found, &restart, &versioned, &v.Version, &v.Digest)
		if errors.Is(err, sql.ErrNoRows) {
			if token == "" {
				return nil
			}
			if swapped, err = rb.Swapped(ctx, tx, token); swapped {
				forget = token
			}
			return err
		}
		if err != nil {
			return err
		}
		inPlace, err := rb.Swapped(ctx, tx, found)
		if err != nil {
			return err
		}
		if inPlace {
			forget = found
			if versioned {
				if err := s.setProjectionVersion(ctx, tx, projection, v); err != nil {
					return err
				}
			}
			if restart {
				if err := s.forget(ctx, tx, projection); err != nil {
					return err
				}
				if err := s.resumes(ctx, tx); err != nil {
					return err
				}
				s.later(tx, coord.NoticeEvents, coord.NoticeResumed)
			}
		}
		// A row with another token is of a rebuild that began after this
		// one's session ended, and finished this one's.
		swapped = inPlace && (token == "" || token == found)
		_, err = s.exec(ctx, tx, `DELETE FROM urdr_rebuilds WHERE name = ?`, projection)
		return err
	})
	if err != nil {
		return false, err
	}
	if forget != "" {
		s.forgetSwap(ctx, rb, lock, forget)
	}
	return swapped, nil
}

// resolve finishes what a rebuild of the projection left to do, unless a
// rebuild of it is in progress, which it reports.
func (s *Store) resolve(ctx context.Context, projection string) (busy bool, err error) {
	rb, ok := s.d.(Rebuilder)
	if !ok {
		return false, nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()
	name := rebuildLock(projection)
	locked, err := s.d.TryLock(ctx, conn, name)
	if err != nil {
		discard(conn)
		return false, err
	}
	if !locked {
		return true, nil
	}
	defer func() {
		uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := errors.Join(s.d.Unguard(uctx, conn), s.d.Unlock(uctx, conn, name)); err != nil {
			discard(conn)
		}
	}()
	if err := s.d.Guard(ctx, conn, guardAfter); err != nil {
		return false, err
	}
	_, err = s.finish(ctx, rb, conn, projection, "")
	return false, err
}

// resolveWait is how long ProjectionVersion waits for a rebuild in
// progress to put the projection's tables in place.
const resolveWait = 5 * time.Second

// ProjectionVersion implements store.Store.
func (s *Store) ProjectionVersion(ctx context.Context, tx *sql.Tx, projection string) (store.ProjectionVersion, bool, error) {
	var q Querier = tx
	_, rebuilder := s.d.(Rebuilder)
	switch st := s.state(tx); {
	case st != nil && st.shadow != nil:
		// In a shadow: the version it is about to record, or else the one
		// recorded.
		if st.shadow.version != nil {
			return *st.shadow.version, true, nil
		}
		q = st.shadow.main
	case st != nil && st.follows == projection:
		// The transaction is advancing the projection: the tables it
		// writes to stay in place, with the version recorded, until it
		// ends, since a rebuild waits for it.
	case rebuilder:
		// The version changes with the tables being put in place: wait
		// for that, briefly, since the transaction may hold what the
		// rebuild waits for.
		if err := s.awaitRebuild(ctx, tx, projection); err != nil {
			return store.ProjectionVersion{}, false, err
		}
	}
	var v store.ProjectionVersion
	err := s.row(ctx, q, `SELECT version, digest FROM urdr_projection_versions WHERE name = ?`, projection).Scan(&v.Version, &v.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ProjectionVersion{}, false, nil
	}
	return v, err == nil, err
}

// SetProjectionVersion implements store.Store.
func (s *Store) SetProjectionVersion(ctx context.Context, tx *sql.Tx, projection string, v store.ProjectionVersion) error {
	if st := s.state(tx); st != nil && st.shadow != nil {
		// Recorded when the shadow's tables are put in place.
		st.shadow.version = &v
		return nil
	}
	return s.setProjectionVersion(ctx, tx, projection, v)
}

func (s *Store) setProjectionVersion(ctx context.Context, q Querier, projection string, v store.ProjectionVersion) error {
	_, err := s.exec(ctx, q, s.d.Upsert(`INSERT INTO urdr_projection_versions (name, version, digest) VALUES (?, ?, ?)`,
		[]string{"name"}, []string{"version", "digest"}), projection, v.Version, v.Digest)
	return err
}

// awaitRebuild waits, for resolveWait at most, until no new tables of
// the projection wait to be put in place, finishing what a rebuild whose
// process stopped left to do.
func (s *Store) awaitRebuild(ctx context.Context, tx *sql.Tx, projection string) error {
	deadline := time.Now().Add(resolveWait)
	for {
		var n int
		if err := s.row(ctx, tx, `SELECT count(*) FROM urdr_rebuilds WHERE name = ?`, projection).Scan(&n); err != nil || n == 0 {
			return err
		}
		busy, err := s.resolve(ctx, projection)
		if err != nil || !busy {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("projection %s: %w", projection, errRebuilding)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}
