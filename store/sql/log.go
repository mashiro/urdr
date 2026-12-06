package sql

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

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/relay"
	"github.com/mashiro/urdr/internal/tracing"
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
	var at int64
	return scanAfter(rows, &at, &at)
}

// readVersioned is readAfter that also returns the version of the
// projection's tables, or nil when none is recorded, as the statement
// that reads the events sees it: each row carries it, joined from the
// one row that records it, so that it costs no statement of its own. It
// is nil too when there is no event.
func (s *Store) readVersioned(ctx context.Context, q Querier, projection string, seq int64, limit int) ([]store.Record, []int64, *store.ProjectionVersion, error) {
	rows, err := s.query(ctx, q, `
		SELECT v.tables_version, v.tables_digest, seq, `+recordColumns+`
		FROM urdr_events
		LEFT JOIN (SELECT version AS tables_version, digest AS tables_digest
		           FROM urdr_projection_versions WHERE name = ?) v ON TRUE
		WHERE seq > ? ORDER BY seq LIMIT ?`, projection, seq, limit)
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	var version sql.NullInt64
	var digest sql.NullString
	var at int64
	records, seqs, err := scanAfter(rows, &at, &version, &digest, &at)
	if err != nil || !version.Valid {
		return records, seqs, nil, err
	}
	return records, seqs, &store.ProjectionVersion{Version: version.Int64, Digest: digest.String}, nil
}

// scanAfter reads rows of the columns scanned into before, the last of
// them the event's seq, scanned into seq, and then recordColumns.
func scanAfter(rows *sql.Rows, seq *int64, before ...any) ([]store.Record, []int64, error) {
	var records []store.Record
	var seqs []int64
	sc := newRecordScanner(before...)
	for rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, nil, err
		}
		records = append(records, sc.rec)
		seqs = append(seqs, *seq)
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

// sequencing is the connection a process sequences on. Its session is
// one the database ends when its client goes silent (Dialect.Guard): the
// transaction on it locks urdr_log's row, which every process's
// sequencer waits for, and a session whose client is gone would
// otherwise hold it for as long as the server takes to notice. A
// process that listens keeps the connection between rounds, so that
// guarding it costs a busy one nothing, and gives it back to the pool,
// as it was, when no round has used it for sequencingIdle or the process
// stops listening; one that does not listen gives it back after each
// round.
type sequencing struct {
	// turn is held by the round that uses the fields below: a process's
	// rounds would wait for each other's lock on urdr_log's row anyway.
	turn chan struct{}
	conn *sql.Conn
	used time.Time
	// idle releases the connection.
	idle *time.Timer
}

// sequencingIdle is how long a process that listens keeps the
// connection it sequences on after a round.
const sequencingIdle = time.Second

// sequencingConn returns the connection to sequence on, taking one from
// the pool when none is kept. The caller holds the turn.
func (s *Store) sequencingConn(ctx context.Context) (*sql.Conn, error) {
	if s.seq.conn != nil {
		return s.seq.conn, nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.d.Guard(ctx, conn, guardAfter); err != nil {
		discard(conn)
		_ = conn.Close()
		return nil, err
	}
	s.seq.conn = conn
	s.seq.idle.Reset(sequencingIdle)
	return conn, nil
}

// releaseSequencing gives the connection the process sequences on back
// to the pool once it has been idle for sequencingIdle, or the process
// no longer listens.
func (s *Store) releaseSequencing() {
	select {
	case s.seq.turn <- struct{}{}:
	default:
		// In use: look again later.
		s.seq.idle.Reset(sequencingIdle)
		return
	}
	defer func() { <-s.seq.turn }()
	if s.seq.conn == nil {
		return
	}
	if idle := time.Since(s.seq.used); idle < sequencingIdle && s.listening.Load() > 0 {
		s.seq.idle.Reset(sequencingIdle - idle)
		return
	}
	s.returnSequencing(context.Background(), true)
}

// returnSequencing gives the connection the process sequences on back to
// the pool, with the limit its session had. When traced, that is in a
// span of its own ("urdr.sequence.release") inside the one in ctx, if
// any; a round whose own span does not record passes false, so that a
// process that does not listen, which gives the connection back after
// each round, pays nothing for it without an SDK. The caller holds the
// turn.
func (s *Store) returnSequencing(ctx context.Context, traced bool) {
	if !traced {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.unguardSequencing(ctx)
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	ctx, span := s.tracer.Start(ctx, "urdr.sequence.release")
	tracing.End(span, s.unguardSequencing(ctx))
}

// unguardSequencing is what returnSequencing does.
func (s *Store) unguardSequencing(ctx context.Context) error {
	err := s.d.Unguard(ctx, s.seq.conn)
	if err != nil {
		discard(s.seq.conn)
	}
	_ = s.seq.conn.Close()
	s.seq.conn = nil
	return err
}

// sequence numbers up to sequenceBatch committed events that have no seq
// yet, in the order of their positions, after the last seq given, and
// returns how many it numbered. The lock on urdr_log's row makes
// sequencers take turns. It is a round in a span, "urdr.sequence": it is
// called when events may wait to be numbered (a transaction that
// appended committed, or the sequencer's look found some), not to look
// for them.
func (s *Store) sequence(ctx context.Context) (n int, err error) {
	select {
	case s.seq.turn <- struct{}{}:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	defer func() { <-s.seq.turn }()
	ctx, span := s.tracer.Start(ctx, "urdr.sequence")
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.Int("urdr.events", n))
		}
		tracing.End(span, err)
	}()
	conn, err := s.sequencingConn(ctx)
	if err != nil {
		return 0, err
	}
	err = s.inConnTx(ctx, conn, func(tx *sql.Tx) error {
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
			s.later(tx, coord.NoticeEvents)
		}
		return nil
	})
	s.seq.used = time.Now()
	if err != nil {
		// Whatever state the connection is in: the session ending
		// releases the row.
		discard(conn)
		_ = conn.Close()
		s.seq.conn = nil
		return 0, err
	}
	if s.listening.Load() == 0 {
		s.returnSequencing(ctx, span.IsRecording())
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
// or until the time given when it is not zero, which it reports as more
// being left; then it moves up the low watermark's bound when it is due.
// Each batch has sequenceTimeout, so that catching up with many events
// is not cut short in the middle of one, and each is called after every
// batch.
func (s *Store) sequenceAll(ctx context.Context, until time.Time, each func()) (more bool, err error) {
	for {
		bctx, cancel := context.WithTimeout(ctx, sequenceTimeout)
		n, err := s.sequence(bctx)
		cancel()
		if err != nil {
			return false, err
		}
		if each != nil {
			each()
		}
		if n < sequenceBatch {
			break
		}
		if !until.IsZero() && time.Now().After(until) {
			more = true
			break
		}
	}
	s.rebound(ctx)
	return more, nil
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
		// A span of its own, "urdr.sequence.bound": the round that was
		// due for it is over.
		bctx, span := s.tracer.Start(bctx, "urdr.sequence.bound", trace.WithNewRoot())
		var err error
		defer func() { tracing.End(span, err) }()
		if err = s.bound(bctx); err != nil {
			// A Delete or Replay holds the gate, a transaction that
			// appends is long, or the database failed: the bound moves
			// the next time.
			slog.DebugContext(ctx, "urdr: moving the sequencer's low watermark failed", "err", err)
			return
		}
		s.dirty.Add(-dirty)
		// The watermark itself moves with the next round, which is short
		// of a batch when nothing is left.
		// The round's own span says how it went.
		if _, err := s.sequence(bctx); err != nil {
			slog.DebugContext(ctx, "urdr: sequencing failed", "err", err)
		}
	}()
}

// boundTimeout bounds one move of the low watermark's bound.
const boundTimeout = 30 * time.Second

// sequenceTimeout bounds one batch of the sequencer, and sequenceFor the
// sequencing a transaction that committed does on its own: with more
// events than it numbers in that time, the rest are left to the next
// round.
const (
	sequenceTimeout = 10 * time.Second
	sequenceFor     = 10 * time.Second
)

// appended is called once a transaction that appended events has
// committed: it has the events sequenced. A process that listens leaves
// them to the sequencer of its Listen while that one comes round, or,
// when another process holds the sequencer's lock or this one's
// sequencer does not come round, to whichever does for the store's
// delay; one that does not listen sequences them before it returns.
func (s *Store) appended(ctx context.Context) {
	if s.listening.Load() == 0 {
		// More events than it numbers in sequenceFor are other
		// processes' too: the next round, or a listening process, goes
		// on.
		if _, err := s.sequenceAll(context.WithoutCancel(ctx), time.Now().Add(sequenceFor), nil); err != nil {
			slog.WarnContext(ctx, "urdr: sequencing appended events failed; a listening process will", "err", err)
		}
		return
	}
	s.wakeSequencer()
	if s.sequencers.Load() > 0 && time.Now().UnixNano()-s.beat.Load() < int64(sequencerStale) {
		return
	}
	// Another process's sequencer hears of the events through the Signal,
	// when there is one, rather than find them on its next look.
	if s.sender != nil {
		s.sender.Send(ctx, coord.NoticeCommitted)
	}
	// No process's sequencer, or this one's has not come round for a
	// while (its connection may hang): the events are not left to it.
	s.sequenceLater()
}

// wakeSequencer has this process's sequencer look for events now.
func (s *Store) wakeSequencer() {
	select {
	case s.committed <- struct{}{}:
	default: // already told
	}
}

// sequenceLater sequences, after the store's delay, the events this
// process's sequencer was not left with, once for the transactions that
// commit meanwhile.
func (s *Store) sequenceLater() {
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
		more, err := s.sequenceAll(context.Background(), time.Now().Add(sequenceFor), nil)
		if err != nil {
			slog.Debug("urdr: sequencing appended events failed", "err", err)
		}
		if more {
			s.sequenceLater()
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

// sequencerLock names the lease of the process that sequences.
const sequencerLock = "urdr:sequencer"

// sequencerHold is the sequencer's lease while this process holds it:
// one of the store's Leases, or the lock of a database session.
type sequencerHold struct {
	lease coord.Lease
	conn  *sql.Conn
}

// tryHold takes the sequencer's lease if it is free: from the store's
// Leases when it has them and they answer, or else as the lock of a
// database session, which a session whose client is gone does not keep
// from the other processes (Dialect.Guard).
func (s *Store) tryHold(ctx context.Context) *sequencerHold {
	tctx, cancel := context.WithTimeout(ctx, sequencerTimeout)
	defer cancel()
	if s.leaser != nil {
		if lease, held, asked := s.leaser.TryAcquire(tctx, sequencerLock); asked {
			if !held {
				return nil
			}
			return &sequencerHold{lease: lease}
		}
	}
	c, err := s.db.Conn(ctx)
	if err != nil {
		return nil
	}
	ok, err := s.d.TryLock(tctx, c, sequencerLock)
	if err == nil && ok {
		err = s.d.Guard(tctx, c, guardAfter)
	}
	if err != nil {
		discard(c)
	}
	if err != nil || !ok {
		_ = c.Close()
		return nil
	}
	return &sequencerHold{conn: c}
}

// release gives the lease up.
func (h *sequencerHold) release(ctx context.Context) {
	if h.lease != nil {
		relay.Release(ctx, h.lease)
		return
	}
	// Closed rather than unlocked: the session ending releases the lock,
	// whatever state the connection is in.
	discard(h.conn)
	_ = h.conn.Close()
}

// lost reports whether the lease is known to be no longer this
// process's.
func (h *sequencerHold) lost() bool {
	if h.lease == nil {
		return false
	}
	select {
	case <-h.lease.Lost():
		return true
	default:
		return false
	}
}

// runSequencer sequences events while it holds the sequencer's lease, and
// tries to take it while it does not, until ctx ends.
func (s *Store) runSequencer(ctx context.Context) {
	var hold *sequencerHold
	release := func() {
		if hold == nil {
			return
		}
		s.sequencers.Add(-1)
		hold.release(ctx)
		hold = nil
	}
	defer release()
	for {
		if hold == nil {
			if hold = s.tryHold(ctx); hold != nil {
				s.beat.Store(time.Now().UnixNano())
				s.sequencers.Add(1)
			}
		}
		wait := sequencerRetry
		if hold != nil {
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
		if hold == nil {
			continue
		}
		if hold.lost() {
			release()
			// The events this process left to its sequencer meanwhile
			// are sequenced by whoever holds the lease now, or by this
			// process after its delay.
			s.sequenceLater()
			continue
		}
		// The check runs on the lock's connection, when the lease is one,
		// so that losing the session, and with it the lock, is noticed.
		// It is bounded: a connection that hangs (the network dropped
		// without closing it) would otherwise keep the process from
		// sequencing for good.
		var q Querier = s.db
		if hold.conn != nil {
			q = hold.conn
		}
		var pending bool
		cctx, cancel := context.WithTimeout(ctx, sequencerTimeout)
		err := s.row(cctx, q, `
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
			// After each batch the sequencer has come round, and the
			// lock's connection, idle meanwhile, is used again before
			// the database takes its client for gone.
			used := time.Now()
			_, err := s.sequenceAll(ctx, time.Time{}, func() {
				if hold == nil {
					return
				}
				s.beat.Store(time.Now().UnixNano())
				if hold.conn == nil || time.Since(used) < guardAfter/4 {
					return
				}
				pctx, cancel := context.WithTimeout(ctx, sequencerTimeout)
				err := hold.conn.PingContext(pctx)
				cancel()
				if err != nil {
					release()
				}
				used = time.Now()
			})
			if err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "urdr: sequencing failed; retrying", "err", err)
			}
			if hold != nil {
				s.beat.Store(time.Now().UnixNano())
			}
		} else {
			s.rebound(ctx)
		}
	}
}
