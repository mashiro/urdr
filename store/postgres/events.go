package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/mashiro/urdr/coord"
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
		order := "ASC"
		if r.Newest {
			order = "DESC"
		}
		columns := recordColumns
		if r.DataOnly {
			columns = `version, data`
		}
		// LIMIT NULL is no limit. The casts keep PostgreSQL from inferring
		// integer, which holds only 32 bits, from the comparisons with 0.
		rows, err := s.db.QueryContext(ctx, `
			SELECT `+columns+` FROM urdr_events
			WHERE stream_type = $1 AND stream_id = $2 AND version > $3 AND ($4::bigint = 0 OR version < $4::bigint)
			ORDER BY version `+order+` LIMIT NULLIF($5::bigint, 0)`, stream.Type, stream.ID, int64(r.After), int64(r.Before), max(r.Limit, 0))
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		defer func() { _ = rows.Close() }()
		var sc *recordScanner
		for rows.Next() {
			if sc == nil {
				sc = newRecordScanner()
				if r.DataOnly {
					sc.args = []any{&sc.version, &sc.rec.Data}
				}
			}
			if err := sc.scan(rows); err != nil {
				yield(store.Record{}, err)
				return
			}
			rec := sc.rec
			if r.DataOnly {
				rec = store.Record{Stream: stream, Version: uint64(sc.version), Data: sc.rec.Data}
			}
			if !yield(rec, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(store.Record{}, err)
		}
	}
}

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
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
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
	err := scanRecord(s.db.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = $1`, int64(position)), &rec)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Record{}, store.ErrUnknownPosition
	}
	return rec, err
}

// LoadSnapshot implements store.Store.
func (s *Store) LoadSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, error) {
	var snap store.Snapshot
	err := s.db.QueryRowContext(ctx, `
		SELECT version, data FROM urdr_snapshots
		WHERE stream_type = $1 AND stream_id = $2 AND state_version = $3 AND ($4::bigint = 0 OR version <= $4::bigint)`,
		stream.Type, stream.ID, stateVersion, int64(upTo)).Scan(&snap.Version, &snap.Data)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Snapshot{}, false, nil
	}
	return snap, err == nil, err
}

// SaveSnapshot implements store.Store.
func (s *Store) SaveSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, snap store.Snapshot) error {
	_, err := s.db.ExecContext(ctx, `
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
// It takes few statements, since each is a round trip: the streams' locks
// in one, with the outcome's reservation, each stream's events inserted
// with the check for its deletion, and the outcome's position recorded at
// the end. The events are announced once the transaction commits.
func (s *Store) Append(ctx context.Context, a store.Append, inline func(context.Context, *sql.Tx, []store.Record) error) ([]store.Record, error) {
	// Locked in one order whatever the command's order, so that two
	// commands on the same streams do not deadlock on each other's
	// versions, and inserted in that order too.
	order := make([]int, len(a.Writes))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		return cmp.Or(cmp.Compare(a.Writes[i].Stream.Type, a.Writes[j].Stream.Type), cmp.Compare(a.Writes[i].Stream.ID, a.Writes[j].Stream.ID))
	})
	locks := make([]string, len(order))
	notify := false
	for i, w := range order {
		locks[i] = streamLock(a.Writes[w].Stream)
		notify = notify || len(a.Writes[w].Events) > 0
	}
	versions := make([]store.StreamVersion, len(a.Writes))
	for i, w := range a.Writes {
		versions[i] = store.StreamVersion{Stream: w.Stream, Version: w.Expected + uint64(len(w.Events))}
	}
	var records []store.Record
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		records = nil
		// Shared with other appends, exclusive with Delete.
		if a.Outcome == nil {
			if _, err := tx.ExecContext(ctx, `
				SELECT pg_advisory_xact_lock_shared(hashtextextended(l, 0)) FROM unnest($1::text[]) AS l`, locks); err != nil {
				return err
			}
		} else {
			// The outcome is reserved in the same statement, before any
			// event: a concurrent repeat of the command waits here for
			// this transaction, then finds the key taken. Its position is
			// recorded once the events have one.
			o := *a.Outcome
			o.Streams = versions
			args, err := reserveArgs(o, a.Retention)
			if err != nil {
				return err
			}
			var reserved bool
			if err := tx.QueryRowContext(ctx, `
				WITH reserved AS (`+reserveSQL+`),
				locked AS (
					SELECT pg_advisory_xact_lock_shared(hashtextextended(l, 0)) FROM unnest($10::text[]) AS l)
				SELECT EXISTS (SELECT FROM reserved) FROM (SELECT count(*) FROM locked) AS done`,
				append(args, locks)...).Scan(&reserved); err != nil {
				return err
			}
			if !reserved {
				return store.ErrDuplicateCommand
			}
		}
		written := make([][]store.Record, len(a.Writes))
		m := a.Metadata
		for _, w := range order {
			write := a.Writes[w]
			if len(write.Events) == 0 {
				// A statement of its own, after the lock: a statement sees
				// what was committed when it began.
				var deleted bool
				if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM urdr_deleted WHERE stream_type = $1 AND stream_id = $2)`,
					write.Stream.Type, write.Stream.ID).Scan(&deleted); err != nil {
					return err
				}
				if deleted {
					return store.ErrDeleted
				}
				continue
			}
			rs, err := insertEvents(ctx, tx, write, a.TraceContext, m)
			if err != nil {
				return err
			}
			written[w] = rs
		}
		var position uint64
		for _, rs := range written {
			for _, r := range rs {
				records = append(records, r)
				position = max(position, r.Position)
			}
		}
		if notify {
			if err := s.later(ctx, tx, coord.NoticeEvents); err != nil {
				return err
			}
		}
		if err := inline(ctx, tx, records); err != nil {
			return err
		}
		if a.Outcome == nil || position == 0 {
			return nil
		}
		_, err := tx.ExecContext(ctx, `UPDATE urdr_commands SET position = $2 WHERE key = $1`, a.Outcome.Key, int64(position))
		return err
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// insertEvents inserts a write's events, unless its stream was deleted
// (ErrDeleted), which the statement, after the lock's, sees: one event
// with VALUES, several with one statement too, from arrays.
func insertEvents(ctx context.Context, tx *sql.Tx, w store.Write, trace string, m store.Metadata) ([]store.Record, error) {
	records := make([]store.Record, len(w.Events))
	for i, e := range w.Events {
		records[i] = store.Record{Stream: w.Stream, Version: w.Expected + uint64(i) + 1, Data: e.Data, Case: e.Case,
			TraceContext: trace, Metadata: m}
	}
	var err error
	if len(w.Events) == 1 {
		r := &records[0]
		err = tx.QueryRowContext(ctx, `
			INSERT INTO urdr_events (stream_type, stream_id, version, event, data, trace_context,
				command, run_id, caused_by, correlation_id, actor)
			SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
			WHERE NOT EXISTS (SELECT FROM urdr_deleted WHERE stream_type = $1 AND stream_id = $2)
			RETURNING position, recorded_at`,
			w.Stream.Type, w.Stream.ID, int64(r.Version), r.Case, r.Data, trace,
			m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor).Scan(&r.Position, &r.RecordedAt)
	} else {
		err = insertMany(ctx, tx, w, trace, m, records)
	}
	switch {
	case isUniqueViolation(err, "urdr_events_stream_version"):
		return nil, store.ErrVersionConflict
	case errors.Is(err, sql.ErrNoRows):
		return nil, store.ErrDeleted
	case err != nil:
		return nil, err
	}
	return records, nil
}

// insertMany inserts the records' events in their order, setting each
// one's position and when it was recorded; sql.ErrNoRows when the stream
// was deleted.
func insertMany(ctx context.Context, tx *sql.Tx, w store.Write, trace string, m store.Metadata, records []store.Record) error {
	cases := make([]string, len(records))
	data := make([][]byte, len(records))
	for i, r := range records {
		cases[i], data[i] = r.Case, r.Data
	}
	rows, err := tx.QueryContext(ctx, `
		INSERT INTO urdr_events (stream_type, stream_id, version, event, data, trace_context,
			command, run_id, caused_by, correlation_id, actor)
		SELECT $1, $2, $3::bigint + e.i, e.event, e.data, $6, $7, $8, $9, $10, $11
		FROM unnest($4::text[], $5::bytea[]) WITH ORDINALITY AS e(event, data, i)
		WHERE NOT EXISTS (SELECT FROM urdr_deleted WHERE stream_type = $1 AND stream_id = $2)
		ORDER BY e.i
		RETURNING version, position, recorded_at`,
		w.Stream.Type, w.Stream.ID, int64(w.Expected), cases, data, trace,
		m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		var version int64
		var position uint64
		var at time.Time
		if err := rows.Scan(&version, &position, &at); err != nil {
			return err
		}
		i := int(uint64(version) - w.Expected - 1)
		if i < 0 || i >= len(records) {
			return fmt.Errorf("postgres: an insert returned version %d of %s", version, w.Stream)
		}
		records[i].Position, records[i].RecordedAt = position, at
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// other is how a command's streams after its first are stored.
type other struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version uint64 `json:"version"`
}

// encodeOthers encodes the streams after the first.
func encodeOthers(streams []store.StreamVersion) ([]byte, error) {
	others := []other{}
	for _, s := range streams[1:] {
		others = append(others, other{Type: s.Stream.Type, ID: s.Stream.ID, Version: s.Version})
	}
	return json.Marshal(others)
}

// streamLock names a stream's advisory lock.
func streamLock(ref store.StreamRef) string {
	return "urdr:stream:" + strconv.Itoa(len(ref.Type)) + ":" + ref.Type + ref.ID
}

// Delete implements store.Store.
func (s *Store) Delete(ctx context.Context, stream store.StreamRef, followers []string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, streamLock(stream)); err != nil {
			return err
		}
		var behind bool
		if err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT FROM urdr_events e CROSS JOIN unnest($3::text[]) AS f(name)
				LEFT JOIN urdr_projections p ON p.name = f.name
				WHERE e.stream_type = $1 AND e.stream_id = $2
				AND (p.name IS NULL OR (p.tx_id, p.position) < (e.tx_id, e.position)))`,
			stream.Type, stream.ID, followers).Scan(&behind); err != nil {
			return err
		}
		if behind {
			return store.ErrBehind
		}
		for _, q := range []string{
			`INSERT INTO urdr_deleted (stream_type, stream_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
			`INSERT INTO urdr_gone (position, tx_id) SELECT position, tx_id FROM urdr_events WHERE stream_type = $1 AND stream_id = $2`,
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

// Reject implements store.Store.
func (s *Store) Reject(ctx context.Context, o store.Outcome, retention time.Duration) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		return reserve(ctx, tx, o, retention)
	})
}

// reserve records an outcome, replacing an expired one with the same key,
// in one statement: ErrDuplicateCommand when the key is taken.
func reserve(ctx context.Context, tx *sql.Tx, o store.Outcome, retention time.Duration) error {
	args, err := reserveArgs(o, retention)
	if err != nil {
		return err
	}
	var recorded bool
	err = tx.QueryRowContext(ctx, reserveSQL, args...).Scan(&recorded)
	if errors.Is(err, sql.ErrNoRows) {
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

// reserveArgs are reserveSQL's arguments for the outcome.
func reserveArgs(o store.Outcome, retention time.Duration) ([]any, error) {
	others, err := encodeOthers(o.Streams)
	if err != nil {
		return nil, err
	}
	first := o.Streams[0]
	return []any{o.Key, first.Stream.Type, first.Stream.ID, o.Command, int64(first.Version), int64(o.Position), o.Rejection, others,
		retention.Microseconds()}, nil
}

// Outcome implements store.Store.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	o := store.Outcome{Key: key}
	var first store.StreamVersion
	var others []byte
	// Without the casts PostgreSQL infers integer, 32 bits, from $2 = 0.
	err := s.db.QueryRowContext(ctx, `
		SELECT stream_type, stream_id, command, version, position, rejection, others FROM urdr_commands
		WHERE key = $1 AND ($2::bigint = 0 OR recorded_at >= now() - $2::bigint * interval '1 microsecond')`,
		key, retention.Microseconds()).
		Scan(&first.Stream.Type, &first.Stream.ID, &o.Command, &first.Version, &o.Position, &o.Rejection, &others)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Outcome{}, false, nil
	}
	if err != nil {
		return store.Outcome{}, false, err
	}
	var rest []other
	if err := json.Unmarshal(others, &rest); err != nil {
		return store.Outcome{}, false, err
	}
	o.Streams = []store.StreamVersion{first}
	for _, r := range rest {
		o.Streams = append(o.Streams, store.StreamVersion{Stream: store.StreamRef{Type: r.Type, ID: r.ID}, Version: r.Version})
	}
	return o, true, nil
}

// Purge implements store.Store.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_commands WHERE recorded_at < now() - $1 * interval '1 microsecond'`,
		retention.Microseconds())
	return err
}
