package postgres

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// Load implements store.Store.
func (s *Store) Load(ctx context.Context, stream store.StreamRef, r store.Range) iter.Seq2[store.Record, error] {
	return func(yield func(store.Record, error) bool) {
		if r.After > math.MaxInt64 {
			return
		}
		if r.Before > math.MaxInt64 {
			r.Before = 0
		}
		var q string
		switch {
		case r.DataOnly && r.Newest:
			q = loadDataDescSQL
		case r.DataOnly:
			q = loadDataAscSQL
		case r.Newest:
			q = loadFullDescSQL
		default:
			q = loadFullAscSQL
		}
		rows, err := s.pool.Query(ctx, q, stream.Type, stream.ID, int64(r.After), int64(r.Before), max(r.Limit, 0))
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		defer rows.Close()
		if r.DataOnly {
			fds := rows.FieldDescriptions()
			binaryFmt := len(fds) == 2 && fds[0].Format == pgx.BinaryFormatCode && fds[1].Format == pgx.BinaryFormatCode
			for rows.Next() {
				var ver uint64
				var data []byte
				if binaryFmt {
					raw := rows.RawValues()
					if len(raw[0]) != 8 {
						yield(store.Record{}, fmt.Errorf("postgres: unexpected version length %d", len(raw[0])))
						return
					}
					ver = binary.BigEndian.Uint64(raw[0])
					if r.ReuseData {
						data = raw[1]
					} else {
						data = bytes.Clone(raw[1])
					}
				} else {
					var v int64
					if err := rows.Scan(&v, &data); err != nil {
						yield(store.Record{}, err)
						return
					}
					ver = uint64(v)
				}
				if !yield(store.Record{Stream: stream, Version: ver, Data: data}, nil) {
					return
				}
			}
			if err := rows.Err(); err != nil {
				yield(store.Record{}, err)
			}
			return
		}
		fds := rows.FieldDescriptions()
		binaryOK := len(fds) == 13 &&
			fds[0].Format == pgx.BinaryFormatCode &&
			fds[3].Format == pgx.BinaryFormatCode &&
			fds[4].Format == pgx.BinaryFormatCode &&
			fds[5].Format == pgx.BinaryFormatCode &&
			fds[10].Format == pgx.BinaryFormatCode
		if binaryOK {
			var prevCase, prevTrace, prevCmd, prevRun, prevCorr, prevActor string
			for rows.Next() {
				raw := rows.RawValues()
				micros := int64(binary.BigEndian.Uint64(raw[4]))
				data := raw[5]
				if !r.ReuseData {
					data = bytes.Clone(data)
				}
				rec := store.Record{
					Position:     binary.BigEndian.Uint64(raw[0]),
					Stream:       stream,
					Version:      binary.BigEndian.Uint64(raw[3]),
					RecordedAt:   time.UnixMicro(micros + pgEpochMicros).UTC(),
					Data:         data,
					Case:         internBytes(raw[6], &prevCase),
					TraceContext: internBytes(raw[7], &prevTrace),
					Metadata: store.Metadata{
						Command:       internBytes(raw[8], &prevCmd),
						RunID:         internBytes(raw[9], &prevRun),
						CausedBy:      binary.BigEndian.Uint64(raw[10]),
						CorrelationID: internBytes(raw[11], &prevCorr),
						Actor:         internBytes(raw[12], &prevActor),
					},
				}
				if !yield(rec, nil) {
					return
				}
			}
			if err := rows.Err(); err != nil {
				yield(store.Record{}, err)
			}
			return
		}
		var sc *recordScanner
		for rows.Next() {
			if sc == nil {
				sc = newRecordScanner()
			}
			if err := sc.scan(rows); err != nil {
				yield(store.Record{}, err)
				return
			}
			if !yield(sc.rec, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(store.Record{}, err)
		}
	}
}

// Pre-built Load queries avoid string concatenation on every Load call.
// LIMIT NULL is no limit. The casts keep PostgreSQL from inferring
// integer, which holds only 32 bits, from the comparisons with 0.
const (
	loadWhereSQL = ` FROM urdr_events
			WHERE stream_type = $1 AND stream_id = $2 AND version > $3 AND ($4::bigint = 0 OR version < $4::bigint)
			ORDER BY version `
	loadLimitSQL    = ` LIMIT NULLIF($5::bigint, 0)`
	loadDataAscSQL  = `SELECT version, data` + loadWhereSQL + `ASC` + loadLimitSQL
	loadDataDescSQL = `SELECT version, data` + loadWhereSQL + `DESC` + loadLimitSQL
	loadFullAscSQL  = `SELECT ` + recordColumns + loadWhereSQL + `ASC` + loadLimitSQL
	loadFullDescSQL = `SELECT ` + recordColumns + loadWhereSQL + `DESC` + loadLimitSQL
)

// Streams implements store.Store. It reads the first event of each stream
// from urdr_events_streams, in the ids' byte order (COLLATE "C"), and its
// last by the stream's versions.
func (s *Store) Streams(ctx context.Context, f store.StreamFilter) ([]store.StreamInfo, error) {
	// Only the conditions the filter has, so that a cached generic plan
	// keeps them as index conditions.
	q := `
		SELECT e.stream_id, l.version, l.recorded_at FROM urdr_events e
		CROSS JOIN LATERAL (
			SELECT version, recorded_at FROM urdr_events
			WHERE stream_type = e.stream_type AND stream_id = e.stream_id
			ORDER BY version DESC LIMIT 1) l
		WHERE e.stream_type = $1 AND e.version = 1`
	args := []any{f.Type}
	from, inclusive, to := f.Bounds()
	if from != "" {
		args = append(args, from)
		op := ">"
		if inclusive {
			op = ">="
		}
		q += ` AND e.stream_id COLLATE "C" ` + op + ` $` + strconv.Itoa(len(args))
	}
	if to != "" {
		args = append(args, to)
		q += ` AND e.stream_id COLLATE "C" < $` + strconv.Itoa(len(args))
	}
	q += ` ORDER BY e.stream_id COLLATE "C"`
	if f.Limit > 0 {
		args = append(args, f.Limit)
		q += ` LIMIT $` + strconv.Itoa(len(args))
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.StreamInfo
	for rows.Next() {
		info := store.StreamInfo{Stream: store.StreamRef{Type: f.Type}}
		if err := rows.Scan(&info.Stream.ID, &info.Version, &info.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, rows.Err()
}

// Event implements store.Store.
func (s *Store) Event(ctx context.Context, position uint64) (store.Record, error) {
	var rec store.Record
	if position > math.MaxInt64 {
		return rec, store.ErrUnknownPosition
	}
	err := scanRecord(s.pool.QueryRow(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = $1`, int64(position)), &rec)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Record{}, store.ErrUnknownPosition
	}
	return rec, err
}

// LoadFromSnapshot implements store.Store in one round trip using a single
// WITH snap ... UNION ALL query, falling back to Load from version 0 if
// onSnapshot rejects the snapshot (e.g. decode failure).
func (s *Store) LoadFromSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64, onSnapshot func(store.Snapshot) bool) iter.Seq2[store.Record, error] {
	return func(yield func(store.Record, error) bool) {
		if upTo > math.MaxInt64 {
			upTo = 0
		}
		rows, err := s.pool.Query(ctx, loadFromSnapshotSQL, stream.Type, stream.ID, stateVersion, int64(upTo))
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		fds := rows.FieldDescriptions()
		binaryFmt := len(fds) == 3 && fds[0].Format == pgx.BinaryFormatCode && fds[1].Format == pgx.BinaryFormatCode && fds[2].Format == pgx.BinaryFormatCode
		fallback := false
		for rows.Next() {
			var isSnap bool
			var ver uint64
			var data []byte
			if binaryFmt {
				raw := rows.RawValues()
				if len(raw[0]) != 1 || len(raw[1]) != 8 {
					rows.Close()
					yield(store.Record{}, fmt.Errorf("postgres: unexpected snapshot row lengths %d, %d", len(raw[0]), len(raw[1])))
					return
				}
				isSnap = raw[0][0] != 0
				ver = binary.BigEndian.Uint64(raw[1])
				data = raw[2]
			} else {
				var v int64
				if err := rows.Scan(&isSnap, &v, &data); err != nil {
					rows.Close()
					yield(store.Record{}, err)
					return
				}
				ver = uint64(v)
			}
			if isSnap {
				if !onSnapshot(store.Snapshot{Version: ver, Data: data}) {
					fallback = true
					break
				}
				continue
			}
			if !yield(store.Record{Stream: stream, Version: ver, Data: data}, nil) {
				rows.Close()
				return
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		if fallback {
			r := store.Range{DataOnly: true, ReuseData: true}
			if upTo != 0 {
				r.Before = upTo + 1
			}
			for rec, err := range s.Load(ctx, stream, r) {
				if !yield(rec, err) {
					return
				}
			}
		}
	}
}

const loadFromSnapshotSQL = `
	WITH snap AS (
		SELECT version, data FROM urdr_snapshots
		WHERE stream_type = $1 AND stream_id = $2 AND state_version = $3 AND ($4::bigint = 0 OR version <= $4::bigint)
	)
	SELECT true AS is_snap, version, data FROM snap
	UNION ALL
	SELECT false AS is_snap, e.version, e.data FROM urdr_events e
	WHERE e.stream_type = $1 AND e.stream_id = $2
	  AND e.version > coalesce((SELECT version FROM snap), 0)
	  AND ($4::bigint = 0 OR e.version <= $4::bigint)
	ORDER BY is_snap DESC, version ASC`

// LoadSnapshot implements store.Store.
func (s *Store) LoadSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, error) {
	var snap store.Snapshot
	var ver int64
	err := s.pool.QueryRow(ctx, `
		SELECT version, data FROM urdr_snapshots
		WHERE stream_type = $1 AND stream_id = $2 AND state_version = $3 AND ($4::bigint = 0 OR version <= $4::bigint)`,
		stream.Type, stream.ID, stateVersion, int64(upTo)).Scan(&ver, &snap.Data)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Snapshot{}, false, nil
	}
	snap.Version = uint64(ver)
	return snap, err == nil, err
}

// SaveSnapshot implements store.Store.
func (s *Store) SaveSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, snap store.Snapshot) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO urdr_snapshots (stream_type, stream_id, state_version, version, data)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (stream_type, stream_id, state_version) DO UPDATE
		SET version = excluded.version, data = excluded.data
		WHERE excluded.version > urdr_snapshots.version`,
		stream.Type, stream.ID, stateVersion, int64(snap.Version), snap.Data)
	return err
}

// Append implements store.Store.
//
// It is one statement besides inline's (urdr_append, in schema.sql): the
// outcome's reservation, the check that no stream written was deleted,
// and the events' insert, which fails when a stream has moved on. The
// events' positions are reserved beforehand (positions) and their time
// is the process's clock, so the statement reads nothing back and inline
// is passed the records before anything is sent. With no inline.Tx, the
// statement and inline's statements are sent together as one pipeline,
// in the implicit transaction that ends at its one Sync, so that the
// append costs one round trip (pipeline); otherwise they run in a READ
// COMMITTED transaction, followed by inline.Tx. It takes no lock of its
// own: Delete waits for the appends that may not have seen the stream
// deleted. The events are announced once the transaction commits.
func (s *Store) Append(ctx context.Context, a store.Append, inline store.Inline) (_ []store.Record, err error) {
	ctx, span := s.tracer.Start(ctx, "urdr.append")
	pipelined := inline.Tx == nil && !s.notReadCommitted.Load()
	var stmts []store.Statement
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.Int("urdr.statements", len(stmts)), attribute.Bool("urdr.pipelined", pipelined))
		}
		tracing.End(span, err)
	}()
	at := time.UnixMicro(time.Now().UnixMicro())
	m := a.Metadata
	var records []store.Record
	var stmtSQL string
	var prepBit uint32
	var args []any
	var pbuf *pipelineBuf
	var n int
	if len(a.Writes) == 1 && len(a.Writes[0].Events) == 1 {
		// Fast path: one stream, one event — scalar parameters, no arrays,
		// no unnest, no sorting, no JSON encoding.
		n = 1
		pos, err := s.positions.takeOne(ctx, s)
		if err != nil {
			return nil, err
		}
		w := a.Writes[0]
		e := w.Events[0]
		ver := w.Expected + 1
		records = []store.Record{{
			Stream: w.Stream, Version: ver, Position: uint64(pos),
			RecordedAt: at, Data: e.Data, Decoded: e.Decoded, Case: e.Case,
			TraceContext: a.TraceContext, Metadata: m,
		}}
		pbuf = getPipelineBuf()
		defer putPipelineBuf(pbuf)
		if a.Outcome == nil {
			stmtSQL, prepBit = appendOneSQL, prepAppendOne
			pbuf.args[0] = w.Stream.Type
			pbuf.args[1] = w.Stream.ID
			pbuf.args[2] = pos
			pbuf.args[3] = int64(ver)
			pbuf.args[4] = e.Case
			pbuf.args[5] = e.Data
			pbuf.args[6] = at
			pbuf.args[7] = a.TraceContext
			pbuf.args[8] = m.Command
			pbuf.args[9] = m.RunID
			pbuf.args[10] = int64(m.CausedBy)
			pbuf.args[11] = m.CorrelationID
			pbuf.args[12] = m.Actor
			args = pbuf.args[:13]
		} else {
			stmtSQL, prepBit = appendOneKeySQL, prepAppendOneKey
			pbuf.args[0] = a.Outcome.Key
			pbuf.args[1] = a.Outcome.Command
			pbuf.args[2] = a.Retention.Microseconds()
			pbuf.args[3] = w.Stream.Type
			pbuf.args[4] = w.Stream.ID
			pbuf.args[5] = pos
			pbuf.args[6] = int64(ver)
			pbuf.args[7] = e.Case
			pbuf.args[8] = e.Data
			pbuf.args[9] = at
			pbuf.args[10] = a.TraceContext
			pbuf.args[11] = m.Command
			pbuf.args[12] = m.RunID
			pbuf.args[13] = int64(m.CausedBy)
			pbuf.args[14] = m.CorrelationID
			pbuf.args[15] = m.Actor
			args = pbuf.args[:16]
		}
	} else {
		for _, w := range a.Writes {
			n += len(w.Events)
		}
		var reserved []int64
		if n > 0 {
			if reserved, err = s.positions.take(ctx, s, n); err != nil {
				return nil, err
			}
		}
		// The records in the order of the writes, and their positions in that
		// order too.
		records = make([]store.Record, 0, n)
		streamTypes, streamIDs := make([]string, len(a.Writes)), make([]string, len(a.Writes))
		versions := make([]store.StreamVersion, len(a.Writes))
		for i, w := range a.Writes {
			streamTypes[i], streamIDs[i] = w.Stream.Type, w.Stream.ID
			versions[i] = store.StreamVersion{Stream: w.Stream, Version: w.Expected + uint64(len(w.Events))}
			for j, e := range w.Events {
				records = append(records, store.Record{Stream: w.Stream, Version: w.Expected + uint64(j) + 1,
					Position: uint64(reserved[len(records)]), RecordedAt: at, Data: e.Data, Decoded: e.Decoded, Case: e.Case,
					TraceContext: a.TraceContext, Metadata: m})
			}
		}
		// Inserted in one order whatever the command's order, so that two
		// commands on the same streams do not deadlock on each other's
		// versions in the unique index: by stream, then version.
		positions, types, ids := make([]int64, n), make([]string, n), make([]string, n)
		eventVersions, cases, data := make([]int64, n), make([]string, n), make([][]byte, n)
		if len(a.Writes) <= 1 {
			for k := range records {
				r := &records[k]
				positions[k], types[k], ids[k] = int64(r.Position), r.Stream.Type, r.Stream.ID
				eventVersions[k], cases[k], data[k] = int64(r.Version), r.Case, r.Data
			}
		} else {
			order := make([]int, n)
			for i := range order {
				order[i] = i
			}
			slices.SortStableFunc(order, func(i, j int) int {
				return cmp.Or(cmp.Compare(records[i].Stream.Type, records[j].Stream.Type), cmp.Compare(records[i].Stream.ID, records[j].Stream.ID))
			})
			for k, i := range order {
				r := &records[i]
				positions[k], types[k], ids[k] = int64(r.Position), r.Stream.Type, r.Stream.ID
				eventVersions[k], cases[k], data[k] = int64(r.Version), r.Case, r.Data
			}
		}
		// The outcome, recorded unless the key (NULL without one) is taken.
		var key *string
		var command string
		var position int64
		others := emptyJSONArray
		if a.Outcome != nil {
			if others, err = encodeOthers(versions); err != nil {
				return nil, err
			}
			k := a.Outcome.Key
			key, command = &k, a.Outcome.Command
			if n > 0 {
				position = int64(records[n-1].Position)
			}
		}
		stmtSQL, prepBit = appendSQL, prepAppend
		args = []any{key, versions[0].Stream.Type, versions[0].Stream.ID, command, int64(versions[0].Version), position, others,
			a.Retention.Microseconds(),
			streamTypes, streamIDs, positions, types, ids, eventVersions, cases, data,
			at, a.TraceContext, m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor}
	}
	if inline.Queue != nil {
		if stmts, err = inline.Queue(ctx, records); err != nil {
			return nil, err
		}
	}
	if pipelined {
		err := s.pipeline(ctx, pbuf, prepBit, stmtSQL, args, stmts)
		if !errors.Is(err, errNotReadCommitted) {
			if err != nil {
				return nil, err
			}
			if n > 0 {
				s.announce(ctx, coord.NoticeEvents)
			}
			return records, nil
		}
		// The sessions' transactions are not READ COMMITTED by default:
		// rolled back, and from now on appended in a transaction that is.
		s.notReadCommitted.Store(true)
		pipelined = false
	}
	// READ COMMITTED whatever the database's default, so that the check
	// for deleted streams sees what committed after the transaction took
	// its id (urdr_append).
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	err = s.run(ctx, tx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmtSQL, args...); err != nil {
			return appendError(err)
		}
		if n > 0 {
			if err := s.later(ctx, tx, coord.NoticeEvents); err != nil {
				return err
			}
		}
		if err := store.Exec(ctx, tx, stmts); err != nil {
			return err
		}
		if inline.Tx != nil {
			return inline.Tx(ctx, tx, records)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// Append function call statements.
const (
	appendSQL = `SELECT urdr_append($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
	$15, $16, $17, $18, $19, $20, $21, $22, $23)`
	appendOneSQL    = `SELECT urdr_append_one($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`
	appendOneKeySQL = `SELECT urdr_append_one_key($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`
)

// pipelineBuf pools pgx.Batch, QueuedQuery and args backing storage so
// Append and Advance avoid heap allocations per round trip.
type pipelineBuf struct {
	b    pgx.Batch
	qq   [4]pgx.QueuedQuery
	ptrs [4]*pgx.QueuedQuery
	args [16]any
}

var pipelineBufPool = sync.Pool{
	New: func() any { return new(pipelineBuf) },
}

func getPipelineBuf() *pipelineBuf {
	return pipelineBufPool.Get().(*pipelineBuf)
}

func putPipelineBuf(p *pipelineBuf) {
	p.b.QueuedQueries = nil
	for i := range p.qq {
		p.qq[i] = pgx.QueuedQuery{}
		p.ptrs[i] = nil
	}
	clear(p.args[:])
	pipelineBufPool.Put(p)
}

// pipeline sends the append call with args and the statements after it as
// one pipeline on a connection of the pool, with one Sync: they run in
// one implicit transaction, which a failing one rolls back, and are
// answered together. With no inline statements it executes directly on the
// acquired connection without batch overhead. The append call and fixed
// inline SQL statements are explicitly prepared once per connection so pgx
// does not invalidate them on errors (duplicate command, version conflict,
// deleted stream).
func (s *Store) pipeline(ctx context.Context, pbuf *pipelineBuf, prepBit uint32, stmtSQL string, args []any, stmts []store.Statement) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	c := conn.Conn()
	if err := s.ensurePrepared(ctx, c, prepBit, stmtSQL); err != nil {
		return appendError(err)
	}
	if len(stmts) == 0 {
		if _, err := c.Exec(ctx, stmtSQL, args...); err != nil {
			return appendError(err)
		}
		return nil
	}
	for i := range stmts {
		s.ensurePreparedInline(ctx, c, stmts[i].Query)
	}
	if pbuf == nil {
		pbuf = getPipelineBuf()
		defer putPipelineBuf(pbuf)
	}
	if total := 1 + len(stmts); total <= len(pbuf.qq) {
		pbuf.qq[0] = pgx.QueuedQuery{SQL: stmtSQL, Arguments: args}
		pbuf.ptrs[0] = &pbuf.qq[0]
		for i, st := range stmts {
			pbuf.qq[1+i] = pgx.QueuedQuery{SQL: st.Query, Arguments: st.Args}
			pbuf.ptrs[1+i] = &pbuf.qq[1+i]
		}
		pbuf.b.QueuedQueries = pbuf.ptrs[:total]
	} else {
		pbuf.b.QueuedQueries = make([]*pgx.QueuedQuery, 0, total)
		pbuf.b.Queue(stmtSQL, args...)
		for _, st := range stmts {
			pbuf.b.Queue(st.Query, st.Args...)
		}
	}
	results := c.SendBatch(ctx, &pbuf.b)
	if _, err := results.Exec(); err != nil {
		_ = results.Close()
		if i, ok := preprocessed(err, stmts); ok {
			return stmts[i].Err(err)
		}
		return appendError(err)
	}
	for i := range stmts {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return statementError(err, i, stmts)
		}
	}
	return results.Close()
}

// statementError is the error of the i-th of the statements queued in a
// batch, as its Err makes it (the error of what follows them when i is
// len(stmts)). An error found before anything was sent (preparing a
// statement, encoding its arguments) is the statement's it names.
func statementError(err error, i int, stmts []store.Statement) error {
	if j, ok := preprocessed(err, stmts); ok {
		i = j
	}
	if i < len(stmts) {
		return stmts[i].Err(err)
	}
	return err
}

// preprocessed reports which of the statements an error found before
// the batch was sent names, if it names one.
func preprocessed(err error, stmts []store.Statement) (int, bool) {
	var pre pgx.ErrPreprocessingBatch
	if !errors.As(err, &pre) {
		return 0, false
	}
	for i, st := range stmts {
		if st.Query == pre.SQL() {
			return i, true
		}
	}
	return 0, false
}

// The SQLSTATEs urdr's PL/pgSQL functions raise.
const (
	codeDeleted          = "UR001"
	codeDuplicate        = "UR002"
	codeNotReadCommitted = "UR003"
	codeLost             = "UR004"
)

// errNotReadCommitted is urdr_append's error in a transaction that is not
// READ COMMITTED, which the pipeline's implicit one is not when the
// session's default is another level.
var errNotReadCommitted = errors.New("postgres: the transaction is not READ COMMITTED")

// appendError is the store's error for urdr_append's.
func appendError(err error) error {
	var pgErr *pgconn.PgError
	switch {
	case !errors.As(err, &pgErr):
		return err
	case pgErr.Code == codeDeleted:
		return store.ErrDeleted
	case pgErr.Code == codeDuplicate:
		return store.ErrDuplicateCommand
	case pgErr.Code == codeNotReadCommitted:
		return errNotReadCommitted
	case isUniqueViolation(err, "urdr_events_stream_version"):
		return store.ErrVersionConflict
	}
	return err
}

// positions hands out the positions of the events the store appends,
// reserved from urdr_events' identity sequence a block at a time, so that
// an append knows its events' positions before it sends anything and
// costs a statement only when a block is used up. The positions of one
// block grow, and a later block's are above an earlier one's; those of
// a block the process does not use (it stops, or an append fails) are
// never used. A block holds more positions while appends use them up
// within a second, and fewer when they last longer than ten.
type positions struct {
	mu    sync.Mutex
	free  []int64
	block int
	last  time.Time
}

// The least and most positions a block holds.
const (
	minBlock = 8
	maxBlock = 4096
)

// takeOne returns one position, reserving a block first when none is left.
func (p *positions) takeOne(ctx context.Context, s *Store) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.free) == 0 {
		if err := p.refill(ctx, s, 1); err != nil {
			return 0, err
		}
	}
	pos := p.free[0]
	p.free = p.free[1:]
	return pos, nil
}

// take returns n positions, growing, reserving a block first when fewer
// are left.
func (p *positions) take(ctx context.Context, s *Store, n int) ([]int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.free) < n {
		if err := p.refill(ctx, s, n); err != nil {
			return nil, err
		}
	}
	taken := p.free[:n:n]
	p.free = p.free[n:]
	return taken, nil
}

// refill reserves at least n-len(p.free) positions, with p.mu held.
func (p *positions) refill(ctx context.Context, s *Store, n int) error {
	now := time.Now()
	switch {
	case p.block == 0:
		p.block = minBlock
	case now.Sub(p.last) < time.Second:
		p.block = min(p.block*2, maxBlock)
	case now.Sub(p.last) > 10*time.Second:
		p.block = max(p.block/2, minBlock)
	}
	more, err := s.reservePositions(ctx, max(p.block, n-len(p.free)))
	if err != nil {
		return err
	}
	p.last = now
	p.free = append(p.free, more...)
	return nil
}

// reservePositions takes n positions from urdr_events' identity sequence,
// in a span of its own (urdr.positions): the sequence's next values,
// which grow, though another process's may come between them.
func (s *Store) reservePositions(ctx context.Context, n int) (_ []int64, err error) {
	ctx, span := s.tracer.Start(ctx, "urdr.positions", trace.WithAttributes(attribute.Int("urdr.positions", n)))
	defer func() { tracing.End(span, err) }()
	var out []int64
	err = s.pool.QueryRow(ctx, `
		SELECT array_agg(nextval(q.seq)) FROM (SELECT pg_get_serial_sequence('urdr_events', 'position')::regclass AS seq) q
		CROSS JOIN generate_series(1, $1)`, n).Scan(&out)
	if err != nil {
		return nil, err
	}
	if len(out) != n {
		return nil, fmt.Errorf("postgres: reserved %d positions, want %d", len(out), n)
	}
	slices.Sort(out)
	return out, nil
}

// emptyJSONArray is the encoded others column for a single-stream command.
var emptyJSONArray = []byte("[]")

// other is how a command's streams after its first are stored.
type other struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version uint64 `json:"version"`
}

// encodeOthers encodes the streams after the first.
func encodeOthers(streams []store.StreamVersion) ([]byte, error) {
	if len(streams) <= 1 {
		return emptyJSONArray, nil
	}
	others := make([]other, len(streams)-1)
	for i, s := range streams[1:] {
		others[i] = other{Type: s.Stream.Type, ID: s.Stream.ID, Version: s.Version}
	}
	return json.Marshal(others)
}

// Delete implements store.Store, taking no lock that appends take, in
// three steps. It first records the stream deleted, in a statement of
// its own, unless a follower is behind already: every append statement
// that begins after that fails (ErrDeleted). It then waits until every
// transaction of the database that was running when that committed has
// ended, since one may have been appending to the stream unaware
// (awaitTransactions).
// Last, in a transaction, it deletes the stream's events, their steps and
// its snapshots, unless a follower has not passed an event appended
// meanwhile: ErrBehind then leaves the stream recorded deleted with its
// events, for a later Delete to delete once the followers have passed
// them. A Delete that stops between the steps leaves the same, and so
// does one that fails in the wait.
func (s *Store) Delete(ctx context.Context, stream store.StreamRef, followers []string) error {
	if behind, err := isBehind(ctx, s.db, stream, followers); err != nil || behind {
		return cmp.Or(err, store.ErrBehind)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO urdr_deleted (stream_type, stream_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		stream.Type, stream.ID); err != nil {
		return err
	}
	if err := s.awaitTransactions(ctx); err != nil {
		return err
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if behind, err := isBehind(ctx, tx, stream, followers); err != nil || behind {
			return cmp.Or(err, store.ErrBehind)
		}
		for _, q := range []string{
			// Another Delete of the stream may have got here first.
			`INSERT INTO urdr_gone (position, tx_id) SELECT position, tx_id FROM urdr_events WHERE stream_type = $1 AND stream_id = $2
				ON CONFLICT DO NOTHING`,
			`DELETE FROM urdr_steps WHERE position IN (SELECT position FROM urdr_events WHERE stream_type = $1 AND stream_id = $2)`,
			`DELETE FROM urdr_events WHERE stream_type = $1 AND stream_id = $2`,
			`DELETE FROM urdr_snapshots WHERE stream_type = $1 AND stream_id = $2`,
		} {
			if _, err := tx.ExecContext(ctx, q, stream.Type, stream.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

// isBehind reports whether one of the followers has not passed an event
// of the stream.
func isBehind(ctx context.Context, q querier, stream store.StreamRef, followers []string) (bool, error) {
	var behind bool
	err := q.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT FROM urdr_events e CROSS JOIN unnest($3::text[]) AS f(name)
			LEFT JOIN urdr_projections p ON p.name = f.name
			WHERE e.stream_type = $1 AND e.stream_id = $2
			AND (p.name IS NULL OR (p.tx_id, p.position) < (e.tx_id, e.position)))`,
		stream.Type, stream.ID, followers).Scan(&behind)
	return behind, err
}

// awaitTransactions waits, in a span of its own (urdr.delete.wait), until
// the transactions of the database that are running now have ended: the
// running ones of the current snapshot whose session is on this database
// (pg_stat_activity, which shows every role's transaction ids). An
// append takes its transaction's id before it checks for deleted streams
// (urdr_append), so one that did not see a stream recorded deleted before
// this began is among them. It looks again after 1 ms, doubling up to
// 100 ms, and waits for a long transaction too.
func (s *Store) awaitTransactions(ctx context.Context) (err error) {
	ctx, span := s.tracer.Start(ctx, "urdr.delete.wait")
	polls := 0
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.Int("urdr.polls", polls))
		}
		tracing.End(span, err)
	}()
	// The 32-bit ids pg_stat_activity shows are the snapshot's 64-bit ones
	// without their epoch.
	const running = `EXISTS (
		SELECT FROM pg_stat_activity a JOIN pg_snapshot_xip(snap) x
		ON a.backend_xid::text::bigint = x::text::bigint % 4294967296
		WHERE a.datname = current_database())`
	var snap string
	var busy bool
	polls++
	if err := s.pool.QueryRow(ctx, `SELECT snap::text, `+running+` FROM pg_current_snapshot() AS snap`).Scan(&snap, &busy); err != nil {
		return err
	}
	for delay := time.Millisecond; busy; delay = min(2*delay, 100*time.Millisecond) {
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		polls++
		if err := s.pool.QueryRow(ctx, `SELECT `+running+` FROM CAST($1 AS pg_snapshot) AS snap`, snap).Scan(&busy); err != nil {
			return err
		}
	}
	return nil
}

// Reject implements store.Store.
func (s *Store) Reject(ctx context.Context, o store.Outcome, retention time.Duration) error {
	others, err := encodeOthers(o.Streams)
	if err != nil {
		return err
	}
	first := o.Streams[0]
	var recorded bool
	err = s.pool.QueryRow(ctx, reserveSQL,
		o.Key, first.Stream.Type, first.Stream.ID, o.Command, int64(first.Version), int64(o.Position), o.Rejection, others,
		retention.Microseconds()).Scan(&recorded)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrDuplicateCommand
	}
	return err
}

// reserveSQL records an outcome under its key, replacing one older than
// the retention ($9, in microseconds; 0 keeps every outcome), and returns
// a row unless the key is taken.
const reserveSQL = `
	INSERT INTO urdr_commands (key, stream_type, stream_id, command, version, position, rejection, others)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	ON CONFLICT (key) DO UPDATE SET stream_type = excluded.stream_type, stream_id = excluded.stream_id,
		command = excluded.command, version = excluded.version, position = excluded.position,
		rejection = excluded.rejection, others = excluded.others, recorded_at = now()
	WHERE $9::bigint > 0 AND urdr_commands.recorded_at < now() - $9::bigint * interval '1 microsecond'
	RETURNING true`

// Outcome implements store.Store.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	o := store.Outcome{Key: key}
	var first store.StreamVersion
	var ver, pos int64
	var others []byte
	// Without the casts PostgreSQL infers integer, 32 bits, from $2 = 0.
	err := s.pool.QueryRow(ctx, `
		SELECT stream_type, stream_id, command, version, position, rejection, others FROM urdr_commands
		WHERE key = $1 AND ($2::bigint = 0 OR recorded_at >= now() - $2::bigint * interval '1 microsecond')`,
		key, retention.Microseconds()).
		Scan(&first.Stream.Type, &first.Stream.ID, &o.Command, &ver, &pos, &o.Rejection, &others)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Outcome{}, false, nil
	}
	if err != nil {
		return store.Outcome{}, false, err
	}
	first.Version, o.Position = uint64(ver), uint64(pos)
	if len(others) <= 2 {
		o.Streams = []store.StreamVersion{first}
		return o, true, nil
	}
	var rest []other
	if err := json.Unmarshal(others, &rest); err != nil {
		return store.Outcome{}, false, err
	}
	o.Streams = make([]store.StreamVersion, 1+len(rest))
	o.Streams[0] = first
	for i, r := range rest {
		o.Streams[1+i] = store.StreamVersion{Stream: store.StreamRef{Type: r.Type, ID: r.ID}, Version: r.Version}
	}
	return o, true, nil
}

// Purge implements store.Store.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM urdr_commands WHERE recorded_at < now() - $1 * interval '1 microsecond'`,
		retention.Microseconds())
	return err
}
