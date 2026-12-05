package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mashiro/urdr/store"
)

// recordColumns are the columns recordScanner reads, in its order.
const recordColumns = `position, stream_type, stream_id, version, recorded_at, data, event, trace_context,
	command, run_id, caused_by, correlation_id, actor`

// recordScanner scans rows of recordColumns, after any columns in before,
// into one record. Made once for the rows of a query, it hands Scan the
// same pointers for each row, and reads the integers as int64s, which
// database/sql would otherwise convert to uint64 through a string.
type recordScanner struct {
	rec                             store.Record
	position, version, at, causedBy int64
	args                            []any
}

func newRecordScanner(before ...any) *recordScanner {
	sc := &recordScanner{}
	r, m := &sc.rec, &sc.rec.Metadata
	sc.args = append(before, &sc.position, &r.Stream.Type, &r.Stream.ID, &sc.version, &sc.at, &r.Data, &r.Case,
		&r.TraceContext, &m.Command, &m.RunID, &sc.causedBy, &m.CorrelationID, &m.Actor)
	return sc
}

// scan reads the row into the scanner's record.
func (sc *recordScanner) scan(rows interface{ Scan(...any) error }) error {
	// A driver may hand out the same bytes for the next row.
	sc.rec.Data = nil
	if err := rows.Scan(sc.args...); err != nil {
		return err
	}
	sc.rec.Position, sc.rec.Version, sc.rec.Metadata.CausedBy = uint64(sc.position), uint64(sc.version), uint64(sc.causedBy)
	sc.rec.RecordedAt = fromMicros(sc.at)
	return nil
}

// event reads the event at the position; sql.ErrNoRows when there is
// none.
func (s *Store) event(ctx context.Context, q Querier, position uint64) (store.Record, error) {
	sc := newRecordScanner()
	err := sc.scan(s.row(ctx, q, `SELECT `+recordColumns+` FROM urdr_events WHERE position = ?`, int64(position)))
	return sc.rec, err
}

// readAfter reads up to limit events after the seq, in seq order, with
// each one's seq.
func (s *Store) readAfter(ctx context.Context, q Querier, seq int64, limit int) ([]store.Record, []int64, error) {
	rows, err := s.query(ctx, q, `SELECT seq, `+recordColumns+` FROM urdr_events WHERE seq > ? ORDER BY seq LIMIT ?`, seq, limit)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	var seqs []int64
	var at int64
	sc := newRecordScanner(&at)
	for rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, nil, err
		}
		records = append(records, sc.rec)
		seqs = append(seqs, at)
	}
	return records, seqs, rows.Err()
}

// place returns the seq of the event at the position, stored or deleted:
// sql.ErrNoRows when no event has the position, and an invalid seq when
// the event is not sequenced yet.
func (s *Store) place(ctx context.Context, q Querier, position uint64) (sql.NullInt64, error) {
	var seq sql.NullInt64
	if position > math.MaxInt64 {
		return seq, sql.ErrNoRows
	}
	err := s.row(ctx, q, `
		SELECT seq FROM urdr_events WHERE position = ?
		UNION ALL SELECT seq FROM urdr_gone WHERE position = ?`, int64(position), int64(position)).Scan(&seq)
	return seq, err
}

// ReadAfter implements store.Store. Events that are committed and not yet
// sequenced are not reported as held back: Listen announces them once
// they are sequenced. After an event that is not sequenced yet it reads
// nothing, and reports events held back.
func (s *Store) ReadAfter(ctx context.Context, position uint64, limit int) ([]store.Record, bool, error) {
	var after int64
	if position > 0 {
		seq, err := s.place(ctx, s.db, position)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, store.ErrUnknownPosition
		}
		if err != nil {
			return nil, false, err
		}
		if !seq.Valid {
			return nil, true, nil
		}
		after = seq.Int64
	}
	records, _, err := s.readAfter(ctx, s.db, after, limit)
	return records, false, err
}

// ReadLatest implements store.Store.
func (s *Store) ReadLatest(ctx context.Context, limit int) ([]store.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.query(ctx, s.db, `SELECT `+recordColumns+` FROM urdr_events WHERE seq IS NOT NULL ORDER BY seq DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	sc := newRecordScanner()
	for rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, err
		}
		records = append(records, sc.rec)
	}
	slices.Reverse(records)
	return records, rows.Err()
}

// sequenceBatch is how many events one transaction of the sequencer
// numbers.
const sequenceBatch = 1000

// sequence numbers up to sequenceBatch committed events that have no seq
// yet, in the order of their positions, after the last seq given, and
// returns how many it numbered. The lock on urdr_log's row makes
// sequencers take turns.
func (s *Store) sequence(ctx context.Context) (int, error) {
	var n int
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var seq, low, safe int64
		if err := s.row(ctx, tx, `SELECT seq, low, safe FROM urdr_log WHERE id = 1 FOR UPDATE`).Scan(&seq, &low, &safe); err != nil {
			return err
		}
		// From the low watermark, by the primary key: a transaction still
		// running may commit an event at any position above it.
		rows, err := s.query(ctx, tx, `SELECT position FROM urdr_events WHERE position > ? AND seq IS NULL ORDER BY position LIMIT ?`,
			low, sequenceBatch)
		if err != nil {
			return err
		}
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		n = len(ids)
		// Every event at or below the bound is committed, so once those
		// read here are numbered, none below it is left.
		newLow := low
		if safe > low && (n < sequenceBatch || ids[n-1] >= safe) {
			newLow = safe
		}
		if n == 0 && newLow == low {
			return nil
		}
		if err := s.number(ctx, tx, ids, seq); err != nil {
			return err
		}
		if _, err := s.exec(ctx, tx, `UPDATE urdr_log SET seq = ?, low = ? WHERE id = 1`, seq+int64(n), newLow); err != nil {
			return err
		}
		if n > 0 {
			s.later(tx, store.NoticeEvents)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	s.dirty.Add(int64(n))
	return n, nil
}

// rangeRuns is the most runs of consecutive positions number updates one
// by one before it updates them all in one statement.
const rangeRuns = 16

// number gives the events at the positions, which are in order, the seqs
// after the one given.
func (s *Store) number(ctx context.Context, tx *sql.Tx, ids []int64, seq int64) error {
	if len(ids) == 0 {
		return nil
	}
	// A run of consecutive positions is one statement that does not
	// change with the positions: every row in its range is one of those
	// read, since no position between them is missing.
	type run struct{ from, to, seq int64 }
	runs := []run{{ids[0], ids[0], seq + 1}}
	for i, id := range ids[1:] {
		if last := &runs[len(runs)-1]; id == last.to+1 {
			last.to = id
		} else {
			runs = append(runs, run{id, id, seq + int64(i) + 2})
		}
	}
	if len(runs) <= rangeRuns {
		for _, r := range runs {
			if _, err := s.exec(ctx, tx, `UPDATE urdr_events SET seq = position + ? WHERE position >= ? AND position <= ?`,
				r.seq-r.from, r.from, r.to); err != nil {
				return err
			}
		}
		return nil
	}
	var b strings.Builder
	b.WriteString(`UPDATE urdr_events SET seq = CASE position`)
	for i, id := range ids {
		b.WriteString(" WHEN ")
		b.WriteString(strconv.FormatInt(id, 10))
		b.WriteString(" THEN ")
		b.WriteString(strconv.FormatInt(seq+int64(i)+1, 10))
	}
	b.WriteString(" ELSE seq END WHERE position IN (")
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(id, 10))
	}
	b.WriteByte(')')
	_, err := tx.ExecContext(ctx, b.String())
	return err
}

// sequenceAll sequences until no committed event is left without a seq,
// then moves up the low watermark's bound when it is due.
func (s *Store) sequenceAll(ctx context.Context) error {
	for {
		n, err := s.sequence(ctx)
		if err != nil {
			return err
		}
		if n < sequenceBatch {
			break
		}
	}
	s.rebound(ctx)
	return nil
}

// rebound moves up the low watermark's bound when enough events were
// sequenced since it last moved, or some were a while ago, so that the
// sequencer does not read again the events it has numbered. It does so on
// its own goroutine, one at a time: the move waits for the transactions
// that are appending to end, and sequencing does not wait with it.
func (s *Store) rebound(ctx context.Context) {
	dirty, last := s.dirty.Load(), s.bounded.Load()
	now := time.Now().UnixNano()
	due := dirty >= boundEvery && now-last >= int64(boundInterval) || dirty > 0 && now-last >= int64(boundIdle)
	if !due || !s.bounding.CompareAndSwap(false, true) {
		return
	}
	s.bounded.Store(now)
	go func() {
		defer s.bounding.Store(false)
		bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), boundTimeout)
		defer cancel()
		if err := s.bound(bctx); err != nil {
			// A Delete or Replay holds the gate, a transaction that
			// appends is long, or the database failed: the bound moves
			// the next time.
			slog.DebugContext(ctx, "urdr: moving the sequencer's low watermark failed", "err", err)
			return
		}
		s.dirty.Add(-dirty)
		// The watermark itself moves with the next round, which is short
		// of a batch when nothing is left.
		if _, err := s.sequence(bctx); err != nil {
			slog.DebugContext(ctx, "urdr: sequencing failed", "err", err)
		}
	}()
}

// boundTimeout bounds one move of the low watermark's bound.
const boundTimeout = 30 * time.Second

// sequenceTimeout bounds the sequencing a transaction that committed
// does on its own.
const sequenceTimeout = 10 * time.Second

// appended is called once a transaction that appended events has
// committed: it has the events sequenced. A process that listens leaves
// them to the sequencer of its Listen while that one comes round, or,
// when another process holds the sequencer's lock or this one's
// sequencer does not come round, to whichever does for the store's
// delay; one that does not listen sequences them before it returns.
func (s *Store) appended(ctx context.Context) {
	if s.listening.Load() == 0 {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sequenceTimeout)
		defer cancel()
		if err := s.sequenceAll(sctx); err != nil {
			slog.WarnContext(ctx, "urdr: sequencing appended events failed; a listening process will", "err", err)
		}
		return
	}
	select {
	case s.committed <- struct{}{}:
	default: // already told
	}
	if s.sequencing.Load() > 0 && time.Now().UnixNano()-s.beat.Load() < int64(sequencerStale) {
		return
	}
	// No process's sequencer, or this one's has not come round for a
	// while (its connection may hang): the events are not left to it.
	s.mu.Lock()
	set := s.fallback
	s.fallback = true
	s.mu.Unlock()
	if set {
		return
	}
	time.AfterFunc(s.sequenceAfter, func() {
		s.mu.Lock()
		s.fallback = false
		s.mu.Unlock()
		sctx, cancel := context.WithTimeout(context.Background(), sequenceTimeout)
		defer cancel()
		if err := s.sequenceAll(sctx); err != nil {
			slog.Debug("urdr: sequencing appended events failed", "err", err)
		}
	})
}

// sequencerPoll is how often the process that holds the sequencer's lock
// looks for events other processes appended, and sequencerRetry how often
// another one tries to take the lock. sequencerTimeout bounds the look,
// on the lock's connection, after which the connection is given up, and
// sequencerStale is how long after the sequencer's last round a
// transaction that appended stops leaving its events to it.
const (
	sequencerPoll    = 50 * time.Millisecond
	sequencerRetry   = time.Second
	sequencerTimeout = 5 * time.Second
	sequencerStale   = time.Second
)

// sequencerLock names the session lock of the process that sequences.
const sequencerLock = "urdr:sequencer"

// runSequencer sequences events while it holds the sequencer's lock, and
// tries to take it while it does not, until ctx ends.
func (s *Store) runSequencer(ctx context.Context) {
	var conn *sql.Conn
	release := func() {
		if conn == nil {
			return
		}
		s.sequencing.Add(-1)
		// Closed rather than unlocked: the session ending releases the
		// lock, whatever state the connection is in.
		discard(conn)
		_ = conn.Close()
		conn = nil
	}
	defer release()
	for {
		if conn == nil {
			if c, err := s.db.Conn(ctx); err == nil {
				tctx, cancel := context.WithTimeout(ctx, sequencerTimeout)
				ok, err := s.d.TryLock(tctx, c, sequencerLock)
				cancel()
				if err == nil && ok {
					conn = c
					s.beat.Store(time.Now().UnixNano())
					s.sequencing.Add(1)
				} else {
					if err != nil {
						discard(c)
					}
					_ = c.Close()
				}
			}
		}
		wait := sequencerRetry
		if conn != nil {
			wait = sequencerPoll
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-s.committed:
			t.Stop()
		case <-t.C:
		}
		if conn == nil {
			continue
		}
		// The check runs on the lock's connection, so that losing the
		// session, and with it the lock, is noticed. It is bounded: a
		// connection that hangs (the network dropped without closing it)
		// would otherwise keep the process from sequencing for good.
		var pending bool
		cctx, cancel := context.WithTimeout(ctx, sequencerTimeout)
		err := s.row(cctx, conn, `
			SELECT EXISTS (SELECT 1 FROM urdr_events
			WHERE position > (SELECT low FROM urdr_log WHERE id = 1) AND seq IS NULL)`).Scan(&pending)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.DebugContext(ctx, "urdr: the sequencer's connection failed", "err", err)
			release()
			// The events this process left to its sequencer meanwhile.
			pending = true
		} else {
			s.beat.Store(time.Now().UnixNano())
		}
		if pending {
			sctx, cancel := context.WithTimeout(ctx, sequenceTimeout)
			err := s.sequenceAll(sctx)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "urdr: sequencing failed; retrying", "err", err)
			}
			if conn != nil {
				s.beat.Store(time.Now().UnixNano())
			}
		} else {
			s.rebound(ctx)
		}
	}
}
