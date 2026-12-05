package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// The barrier tells when no transaction that appends is in progress, with
// row locks alone.
//
// urdr_barrier holds a row for each generation, usually one. A transaction
// that appends locks the latest row FOR SHARE before it inserts an event,
// and so holds it until it ends. Whoever needs the transactions that
// append to have ended adds a row for the next generation, which those
// beginning from then on lock instead, and then locks the earlier rows
// FOR UPDATE, which waits for the transactions holding them, and deletes
// them, so that a transaction that read an earlier generation and locks
// it late finds no row and reads again. Waiting on rows that get no new
// holders, it is not kept waiting by the transactions that keep
// beginning.
//
// The low watermark's bound moves up this way (bound): the events at or
// below the highest position read before the new generation was added
// were all inserted by transactions of the earlier generations, which
// have ended once their rows are locked.
//
// Delete and Replay also hold appends back until they end (closeGate):
// the row they add is gated, which tells a transaction that locks it to
// roll back and wait for the row of urdr_gate, which they hold FOR UPDATE
// until they end, having added an open row. If they end without it, the
// first to get the gate's row adds the open row in their place.

// errGated is the barrier being closed: appends wait for the gate.
var errGated = errors.New("sqlstore: appends are held back")

// enter makes the transaction one that appends: it holds the barrier's
// latest row until it ends. It is errGated while appends are held back.
func (s *Store) enter(ctx context.Context, tx *sql.Tx) error {
	for range 1000 {
		var gen int64
		var gated bool
		err := s.row(ctx, tx, `SELECT gen, gated FROM urdr_barrier ORDER BY gen DESC LIMIT 1 FOR SHARE`).Scan(&gen, &gated)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// The row read was deleted before it was locked: read again.
			continue
		case err != nil:
			return err
		case gated:
			return errGated
		}
		return nil
	}
	return errors.New("sqlstore: urdr_barrier has no row: run Migrate")
}

// awaitGate waits until whatever holds appends back has ended, and opens
// the barrier if that ended without doing so.
func (s *Store) awaitGate(ctx context.Context) error {
	for {
		err := s.inTx(ctx, func(tx *sql.Tx) error {
			var id int
			if err := s.row(ctx, tx, `SELECT id FROM urdr_gate WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
				return err
			}
			top, gated, err := s.generation(ctx, tx)
			if err != nil || !gated {
				return err
			}
			_, err = s.exec(ctx, tx, `INSERT INTO urdr_barrier (gen, gated) VALUES (?, FALSE)`, top+1)
			return err
		})
		// The wait for the gate may run into the database's limit on
		// waiting for a lock.
		if err == nil || ctx.Err() != nil || !s.d.IsTransient(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// generation reads the barrier's latest generation, and whether it is
// gated.
func (s *Store) generation(ctx context.Context, q Querier) (int64, bool, error) {
	var gen int64
	var gated bool
	err := s.row(ctx, q, `SELECT gen, gated FROM urdr_barrier ORDER BY gen DESC LIMIT 1`).Scan(&gen, &gated)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return gen, gated, err
}

// drain waits, in the transaction, for the transactions that append
// holding the barrier's rows up to the generation, and deletes the rows.
//
// It locks and deletes each row by its key. A statement that locks a
// range of them (WHERE gen <= ?) would, where the database locks the
// records its scan passes (InnoDB), also ask for the row after the
// range, which the transactions appending now hold: those beginning
// would then queue behind it, and wait with it for the ones in progress.
func (s *Store) drain(ctx context.Context, tx *sql.Tx, upTo int64) error {
	rows, err := s.query(ctx, tx, `SELECT gen FROM urdr_barrier WHERE gen <= ? ORDER BY gen`, upTo)
	if err != nil {
		return err
	}
	var gens []int64
	for rows.Next() {
		var gen int64
		if err := rows.Scan(&gen); err != nil {
			_ = rows.Close()
			return err
		}
		gens = append(gens, gen)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, gen := range gens {
		// A row another drain deleted meanwhile is not there to lock.
		var locked int64
		err := s.row(ctx, tx, `SELECT gen FROM urdr_barrier WHERE gen = ? FOR UPDATE`, gen).Scan(&locked)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if _, err := s.exec(ctx, tx, `DELETE FROM urdr_barrier WHERE gen = ?`, gen); err != nil {
			return err
		}
	}
	return nil
}

// closeGate holds appends back until the transaction ends: once it
// returns, no transaction that appends is in progress, and none begins.
// The transaction calls the function it returns as the last thing before
// it commits.
func (s *Store) closeGate(ctx context.Context, tx *sql.Tx) (open func() error, err error) {
	var id int
	if err := s.row(ctx, tx, `SELECT id FROM urdr_gate WHERE id = 1 FOR UPDATE`).Scan(&id); err != nil {
		return nil, err
	}
	// Committed at once, outside the transaction, so that the
	// transactions that append see it; holding the gate's row, no one
	// else adds a generation meanwhile.
	top, _, err := s.generation(ctx, s.db)
	if err != nil {
		return nil, err
	}
	if _, err := s.exec(ctx, s.db, `INSERT INTO urdr_barrier (gen, gated) VALUES (?, TRUE)`, top+1); err != nil {
		return nil, err
	}
	if err := s.drain(ctx, tx, top); err != nil {
		return nil, err
	}
	return func() error {
		_, err := s.exec(ctx, tx, `INSERT INTO urdr_barrier (gen, gated) VALUES (?, FALSE)`, top+2)
		return err
	}, nil
}

// gated runs fn in a transaction that holds appends back, after
// sequencing every event appended before it.
func (s *Store) gated(ctx context.Context, fn func(tx *sql.Tx) error) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		open, err := s.closeGate(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := s.sequenceAll(ctx, time.Time{}, nil); err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			return err
		}
		return open()
	})
	if err != nil {
		// The barrier is left gated: open it now rather than leave it to
		// the next append.
		octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = s.awaitGate(octx)
		cancel()
	}
	return err
}

// boundEvery is how many events are sequenced before the low watermark's
// bound is moved up again, boundInterval the least time between two
// moves, and boundIdle how long after a move fewer events wait for the
// next.
const (
	boundEvery    = 1024
	boundInterval = 200 * time.Millisecond
	boundIdle     = time.Second
)

// bound moves up the bound of the low watermark (urdr_log.safe): the
// highest position at or below which no transaction can still commit an
// event. The sequencer moves the watermark up to it once it has numbered
// the events below it.
func (s *Store) bound(ctx context.Context) error {
	var highest int64
	if err := s.row(ctx, s.db, `SELECT coalesce(max(position), 0) FROM urdr_events`).Scan(&highest); err != nil {
		return err
	}
	var top int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// Not waiting for a Delete or Replay that holds the gate: the
		// bound can move later.
		var id int
		if err := s.row(ctx, tx, `SELECT id FROM urdr_gate WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
			return err
		}
		var gated bool
		var err error
		if top, gated, err = s.generation(ctx, tx); err != nil {
			return err
		}
		if gated {
			return errGated
		}
		_, err = s.exec(ctx, tx, `INSERT INTO urdr_barrier (gen, gated) VALUES (?, FALSE)`, top+1)
		return err
	})
	if err != nil {
		return err
	}
	if err := s.inTx(ctx, func(tx *sql.Tx) error { return s.drain(ctx, tx, top) }); err != nil {
		return err
	}
	// In a statement of its own, which holds the row of urdr_log, that
	// the sequencers wait for, no longer than it runs: the transactions
	// of the earlier generations have ended for good.
	_, err = s.exec(ctx, s.db, `UPDATE urdr_log SET safe = ? WHERE id = 1 AND safe < ?`, highest, highest)
	return err
}
