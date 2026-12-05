package sqlstore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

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
		s.later(tx, store.NoticeEvents, store.NoticeResumed)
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
		return s.withLock(ctx, rebuildLock(projection), func(lock *sql.Conn) error {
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
	return s.withLock(ctx, rebuildLock(projection), func(lock *sql.Conn) error {
		return s.buildShadow(ctx, rb, lock, projection, tables, reset, main, fill)
	})
}

// lockKeepAlive is how often the connection that holds the session lock
// of a projection's rebuilds is used while the tables are built
// elsewhere, so that neither the server nor a proxy closes it for being
// idle, which would release the lock.
const lockKeepAlive = 2 * time.Second

// settleTimeout bounds finding out what became of a swap whose
// connection failed.
const settleTimeout = time.Minute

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
	if _, err := s.finish(ctx, rb, lock, projection); err != nil {
		return err
	}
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
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_ = shadow.Close(cctx)
	}()
	st := &txState{shadow: &shadowState{main: main}}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	// The lock's connection is idle while the tables are built.
	alive := keepAlive(ctx, lock)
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
	token := make([]byte, 12)
	_, _ = rand.Read(token)
	v := st.shadow.version
	if v == nil {
		v = &store.ProjectionVersion{}
	}
	// On the lock's connection, as everything from here on: a session
	// that ended, and so lost the lock to another process, records
	// nothing and swaps nothing.
	if _, err := s.exec(ctx, lock, `INSERT INTO urdr_rebuilds (name, token, starts_over, versioned, version, digest) VALUES (?, ?, ?, ?, ?, ?)`,
		projection, hex.EncodeToString(token), fill == nil, st.shadow.version != nil, v.Version, v.Digest); err != nil {
		return err
	}
	swapErr := s.awaitFollower(ctx, lock, projection)
	if swapErr == nil {
		swapErr = shadow.Swap(ctx, lock, tables, hex.EncodeToString(token))
	}
	// Whatever Swap returned, the mark tells whether the tables are in
	// place, and the row's changes are made, or not, by that.
	swapped, err := s.settle(context.WithoutCancel(ctx), rb, lock, projection)
	if swapped {
		return err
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
		_, made, err := s.lockPlace(ctx, tx, projection)
		if err != nil || !made {
			return err
		}
		// A projection that is not advanced has no place: leave none.
		_, err = s.exec(ctx, tx, `DELETE FROM urdr_projections WHERE name = ? AND seq = 0`, projection)
		return err
	})
}

// settle finishes the rebuild whose swap was tried on the connection,
// which held the session lock of the projection's rebuilds, and reports
// whether its tables are in place. When the connection has failed, it
// takes the lock again on another one, which waits for the session of
// the first to end, and with it for a swap that is still running there.
// When it cannot, the row of urdr_rebuilds stays for the next process
// that looks (resolve).
func (s *Store) settle(ctx context.Context, rb Rebuilder, lock *sql.Conn, projection string) (swapped bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, settleTimeout)
	defer cancel()
	for range 3 {
		if swapped, err = s.finish(ctx, rb, lock, projection); err == nil || swapped {
			return swapped, err
		}
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		perr := lock.PingContext(pctx)
		cancel()
		if perr != nil {
			// The session is gone, or will be: the lock is taken again.
			discard(lock)
			err = s.withLock(ctx, rebuildLock(projection), func(conn *sql.Conn) error {
				var err error
				swapped, err = s.finish(ctx, rb, conn, projection)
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

// finish makes the changes the projection's row of urdr_rebuilds records,
// if its tables were put in place, which it reports, and deletes the
// row. The connection holds the session lock of the projection's
// rebuilds, so no rebuild of it is in progress, and no swap can still
// happen.
func (s *Store) finish(ctx context.Context, rb Rebuilder, lock *sql.Conn, projection string) (bool, error) {
	var token string
	var swapped, restart bool
	err := s.inConnTx(ctx, lock, func(tx *sql.Tx) error {
		token, swapped, restart = "", false, false
		var versioned bool
		var v store.ProjectionVersion
		err := s.row(ctx, tx, `SELECT token, starts_over, versioned, version, digest FROM urdr_rebuilds WHERE name = ? FOR UPDATE`, projection).
			Scan(&token, &restart, &versioned, &v.Version, &v.Digest)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if swapped, err = rb.Swapped(ctx, tx, token); err != nil {
			return err
		}
		if swapped {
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
				s.later(tx, store.NoticeEvents, store.NoticeResumed)
			}
		}
		_, err = s.exec(ctx, tx, `DELETE FROM urdr_rebuilds WHERE name = ?`, projection)
		return err
	})
	if err != nil {
		return false, err
	}
	if !swapped {
		return false, nil
	}
	return true, rb.Forget(ctx, lock, token)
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
		if err := s.d.Unlock(context.WithoutCancel(ctx), conn, name); err != nil {
			discard(conn)
		}
	}()
	_, err = s.finish(ctx, rb, conn, projection)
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
