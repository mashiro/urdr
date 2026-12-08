package postgres

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

// The places readAfter reads from, as a subquery giving the transaction id
// and position to read after: a projection's or reactor's (no row read
// yet starts from the first event), or an event's, which gives no row
// when no event, stored or deleted, has the position.
const (
	followerFrom = `SELECT coalesce(p.tx_id, '0'::xid8) AS tx_id, coalesce(p.position, 0) AS position
		FROM (SELECT) AS one LEFT JOIN urdr_projections p ON p.name = $2`
	// A reactor partition's ($2), with whether its reactor ($3) is
	// paused.
	reactorFrom = `SELECT coalesce(p.tx_id, '0'::xid8) AS tx_id, coalesce(p.position, 0) AS position,
		EXISTS (SELECT FROM urdr_paused WHERE name = $3) AS paused
		FROM (SELECT) AS one LEFT JOIN urdr_projections p ON p.name = $2`
	positionFrom = `SELECT '0'::xid8 AS tx_id, 0::bigint AS position WHERE $2::bigint = 0
		UNION ALL (SELECT tx_id, position FROM urdr_events WHERE position = $2::bigint
			UNION ALL SELECT tx_id, position FROM urdr_gone WHERE position = $2::bigint LIMIT 1)`
)

// The statements reading after a place: with $1 the limit, and $2 the
// projection's or reactor's name, or the event's position. reactorRead is
// readReactor's: with $2 the reactor partition's name and $3 its
// reactor's, it reads no event while the reactor is paused, and its rows
// begin with whether it is.
var (
	followerRead = readAfterSQL(followerFrom, false)
	positionRead = readAfterSQL(positionFrom, false)
	reactorRead  = readAfterSQL(reactorFrom, true)
)

// readAfterSQL is readAfter's statement reading after the place from
// names; with pausable, from also tells whether what reads is paused.
func readAfterSQL(from string, pausable bool) string {
	var paused, pausedColumn, unlessPaused string
	if pausable {
		paused, pausedColumn, unlessPaused = `f.paused, `, `, f.paused`, ` AND NOT f.paused`
	}
	// Every column of the batch is coalesced, so that a row with no event
	// (position 0) scans: it carries held when there is nothing to read.
	// The ORDER BY names b.tx_id, not the text output column tx_text.
	return `
		WITH f AS MATERIALIZED (
			-- Held back: an event at or above the horizon after the place,
			-- found as the first one after the later of the two, which an
			-- index scan finds at once. Computed once, not for each row.
			SELECT f.*, (SELECT true FROM urdr_events h
				WHERE (h.tx_id, h.position) > (greatest(f.horizon, f.tx_id), CASE WHEN f.horizon > f.tx_id THEN 0 ELSE f.position END)
				ORDER BY h.tx_id, h.position LIMIT 1) IS NOT NULL AS held
			FROM (SELECT f.tx_id, f.position, pg_snapshot_xmin(pg_current_snapshot()) AS horizon` + pausedColumn + ` FROM (` + from + `) AS f) AS f
		)
		SELECT ` + paused + `f.held, f.tx_id::text, f.position,
			coalesce(b.tx_id::text, ''), coalesce(b.position, 0), coalesce(b.stream_type, ''), coalesce(b.stream_id, ''),
			coalesce(b.version, 0), coalesce(b.recorded_at, 'epoch'), coalesce(b.data, ''), coalesce(b.event, ''),
			coalesce(b.trace_context, ''), coalesce(b.command, ''), coalesce(b.run_id, ''), coalesce(b.caused_by, 0),
			coalesce(b.correlation_id, ''), coalesce(b.actor, '')
		FROM f LEFT JOIN LATERAL (
			SELECT e.* FROM urdr_events e
			WHERE (e.tx_id, e.position) > (f.tx_id, f.position) AND e.tx_id < f.horizon` + unlessPaused + `
			ORDER BY e.tx_id, e.position
			LIMIT $1
		) AS b ON true
		ORDER BY b.tx_id, b.position`
}

// pgEpochMicros is PostgreSQL's timestamp epoch (2000-01-01 00:00:00 UTC)
// as Unix microseconds.
const pgEpochMicros = 946684800_000_000

// internBytes returns a string for b, reusing *prev when identical (Go
// compares string(b) == *prev without allocating).
func internBytes(b []byte, prev *string) string {
	if len(b) == 0 {
		return ""
	}
	if string(b) == *prev {
		return *prev
	}
	s := string(b)
	*prev = s
	return s
}

// scanAfter reads the rows of readAfter's statement, database/sql's or
// pgx's, scanning the columns the statement has before readAfter's (those
// of reactorRead) into first. For pgx.Rows in binary format it decodes
// RawValues directly, avoiding per-row string allocations for constant and
// repeated columns (after.txID, stream_type, event, command, etc.).
func scanAfter(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}, first ...any) ([]store.Record, []string, bool, place, bool, error) {
	if pgRows, ok := rows.(pgx.Rows); ok {
		if len(first) <= 1 {
			var pausedPtr *bool
			if len(first) == 1 {
				pausedPtr, ok = first[0].(*bool)
			}
			if ok {
				return scanAfterPGX(pgRows, pausedPtr)
			}
		}
	}
	var records []store.Record
	var txIDs []string
	var held, found bool
	var after place
	var txID string
	sc := newRecordScanner(append(first, &held, &after.txID, &after.position, &txID)...)
	for rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, nil, false, place{}, false, err
		}
		found = true
		if sc.rec.Position == 0 {
			continue
		}
		records = append(records, sc.rec)
		txIDs = append(txIDs, txID)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, false, place{}, false, err
	}
	return records, txIDs, held, after, found, nil
}

func scanAfterPGX(rows pgx.Rows, pausedPtr *bool) ([]store.Record, []string, bool, place, bool, error) {
	off := 0
	if pausedPtr != nil {
		off = 1
	}
	fds := rows.FieldDescriptions()
	// Verify expected column count and binary format for fixed-width columns:
	// [paused], held, after.txID(text), after.pos(int8), txID(text),
	// pos(int8), stream_type(text), stream_id(text), ver(int8), recorded_at(timestamptz),
	// data(bytea), event(text), trace_context(text), command(text), run_id(text),
	// caused_by(int8), correlation_id(text), actor(text).
	binaryOK := len(fds) == off+17 &&
		(off == 0 || fds[0].Format == pgx.BinaryFormatCode) &&
		fds[off+0].Format == pgx.BinaryFormatCode &&
		fds[off+2].Format == pgx.BinaryFormatCode &&
		fds[off+4].Format == pgx.BinaryFormatCode &&
		fds[off+7].Format == pgx.BinaryFormatCode &&
		fds[off+8].Format == pgx.BinaryFormatCode &&
		fds[off+9].Format == pgx.BinaryFormatCode &&
		fds[off+14].Format == pgx.BinaryFormatCode
	if !binaryOK {
		var first []any
		if pausedPtr != nil {
			first = []any{pausedPtr}
		}
		var records []store.Record
		var txIDs []string
		var held, found bool
		var after place
		var txID string
		sc := newRecordScanner(append(first, &held, &after.txID, &after.position, &txID)...)
		for rows.Next() {
			if err := sc.scan(rows); err != nil {
				return nil, nil, false, place{}, false, err
			}
			found = true
			if sc.rec.Position == 0 {
				continue
			}
			records = append(records, sc.rec)
			txIDs = append(txIDs, txID)
		}
		if err := rows.Err(); err != nil {
			return nil, nil, false, place{}, false, err
		}
		return records, txIDs, held, after, found, nil
	}
	var records []store.Record
	var txIDs []string
	var held, found bool
	var after place
	var prevTxID, prevType, prevCase, prevTrace, prevCmd, prevRun, prevCorr, prevActor string
	for rows.Next() {
		raw := rows.RawValues()
		if !found {
			found = true
			if pausedPtr != nil {
				*pausedPtr = len(raw[0]) > 0 && raw[0][0] != 0
			}
			held = len(raw[off+0]) > 0 && raw[off+0][0] != 0
			after.txID = string(raw[off+1])
			after.position = int64(binary.BigEndian.Uint64(raw[off+2]))
		}
		pos := int64(binary.BigEndian.Uint64(raw[off+4]))
		if pos == 0 {
			continue
		}
		micros := int64(binary.BigEndian.Uint64(raw[off+8]))
		rec := store.Record{
			Position: uint64(pos),
			Stream: store.StreamRef{
				Type: internBytes(raw[off+5], &prevType),
				ID:   string(raw[off+6]),
			},
			Version:      binary.BigEndian.Uint64(raw[off+7]),
			RecordedAt:   time.UnixMicro(micros + pgEpochMicros).UTC(),
			Data:         bytes.Clone(raw[off+9]),
			Case:         internBytes(raw[off+10], &prevCase),
			TraceContext: internBytes(raw[off+11], &prevTrace),
			Metadata: store.Metadata{
				Command:       internBytes(raw[off+12], &prevCmd),
				RunID:         internBytes(raw[off+13], &prevRun),
				CausedBy:      binary.BigEndian.Uint64(raw[off+14]),
				CorrelationID: internBytes(raw[off+15], &prevCorr),
				Actor:         internBytes(raw[off+16], &prevActor),
			},
		}
		records = append(records, rec)
		txIDs = append(txIDs, internBytes(raw[off+3], &prevTxID))
	}
	if err := rows.Err(); err != nil {
		return nil, nil, false, place{}, false, err
	}
	return records, txIDs, held, after, found, nil
}

// place is a place in the order events are read in: the transaction id
// and position of the last event before it, or zero for the beginning.
type place struct {
	txID     string
	position int64
}

// ReadAfter implements store.Store.
func (s *Store) ReadAfter(ctx context.Context, position uint64, limit int) ([]store.Record, bool, error) {
	if position > math.MaxInt64 {
		return nil, false, store.ErrUnknownPosition
	}
	rows, err := s.pool.Query(ctx, positionRead, limit, int64(position))
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	records, _, held, _, found, err := scanAfter(rows)
	if err == nil && !found {
		err = store.ErrUnknownPosition
	}
	return records, held, err
}

// ReadLatest implements store.Store.
func (s *Store) ReadLatest(ctx context.Context, limit int) ([]store.Record, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+recordColumns+` FROM urdr_events
		WHERE tx_id < pg_snapshot_xmin(pg_current_snapshot())
		ORDER BY tx_id DESC, position DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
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
