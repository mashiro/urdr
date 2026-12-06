package postgres

import (
	"context"
	"math"
	"slices"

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

// readAfter reads up to limit events after the place the statement read
// (followerRead or positionRead) names with arg, in (tx_id, position)
// order, only from transactions older than every running one: an event's
// transaction may commit after one with a later position, and reading by
// position alone would pass it over. It returns the events, each one's
// transaction id, whether committed events are held back by a running
// transaction, the place it read after, and whether there is such a
// place.
//
// It is one statement, so its read and its check for held events see one
// snapshot, and the horizon is that snapshot's: a transaction in another
// database ending between two statements would otherwise hide events from
// both, and its end is not announced here.
func readAfter(ctx context.Context, q querier, read string, limit int, arg any) ([]store.Record, []string, bool, place, bool, error) {
	rows, err := q.QueryContext(ctx, read, limit, arg)
	if err != nil {
		return nil, nil, false, place{}, false, err
	}
	defer func() { _ = rows.Close() }()
	return scanAfter(rows)
}

// The statements readAfter runs: with $1 the limit, and $2 the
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

// scanAfter reads the rows of readAfter's statement, database/sql's or
// pgx's, scanning the columns the statement has before readAfter's (those
// of reactorRead) into first.
func scanAfter(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}, first ...any) ([]store.Record, []string, bool, place, bool, error) {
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
	records, _, held, _, found, err := readAfter(ctx, s.db, positionRead, limit, int64(position))
	if err == nil && !found {
		err = store.ErrUnknownPosition
	}
	return records, held, err
}

// ReadLatest implements store.Store.
func (s *Store) ReadLatest(ctx context.Context, limit int) ([]store.Record, error) {
	var horizon string
	if err := s.db.QueryRowContext(ctx, `SELECT pg_snapshot_xmin(pg_current_snapshot())::text`).Scan(&horizon); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT tx_id::text, `+recordColumns+` FROM urdr_events
		WHERE tx_id < $1::xid8
		ORDER BY urdr_events.tx_id DESC, position DESC
		LIMIT $2`, horizon, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	var txID string
	sc := newRecordScanner(&txID)
	for rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, err
		}
		records = append(records, sc.rec)
	}
	slices.Reverse(records)
	return records, rows.Err()
}
