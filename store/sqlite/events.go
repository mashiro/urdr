package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"strings"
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
		// The limit is applied while reading, which stops SQLite walking the
		// index, rather than in the statement: a limit the caller chooses
		// would make a statement for each, each prepared and kept.
		rows, err := s.reader(ctx).QueryContext(ctx, `SELECT `+columns+` FROM urdr_events
			WHERE stream_type = ? AND stream_id = ? AND version > ? AND (? = 0 OR version < ?)
			ORDER BY version `+order, stream.Type, stream.ID, int64(r.After), int64(r.Before), int64(r.Before))
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		defer func() { _ = rows.Close() }()
		var sc *recordScanner
		for n := 0; (r.Limit <= 0 || n < r.Limit) && rows.Next(); n++ {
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
// from urdr_events_streams, in the ids' byte order (SQLite compares text
// as bytes), and its last by the stream's versions.
func (s *Store) Streams(ctx context.Context, f store.StreamFilter) ([]store.StreamInfo, error) {
	q := `
		SELECT e.stream_id, l.version, l.recorded_at FROM urdr_events e
		JOIN urdr_events l ON l.stream_type = e.stream_type AND l.stream_id = e.stream_id
			AND l.version = (SELECT max(version) FROM urdr_events
				WHERE stream_type = e.stream_type AND stream_id = e.stream_id)
		WHERE e.stream_type = ? AND e.version = 1`
	args := []any{f.Type}
	from, inclusive, to := f.Bounds()
	if from != "" {
		args = append(args, from)
		if inclusive {
			q += ` AND e.stream_id >= ?`
		} else {
			q += ` AND e.stream_id > ?`
		}
	}
	if to != "" {
		args = append(args, to)
		q += ` AND e.stream_id < ?`
	}
	q += ` ORDER BY e.stream_id`
	if f.Limit > 0 {
		args = append(args, f.Limit)
		q += ` LIMIT ?`
	}
	rows, err := s.reader(ctx).QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []store.StreamInfo
	for rows.Next() {
		info := store.StreamInfo{Stream: store.StreamRef{Type: f.Type}}
		var at int64
		if err := rows.Scan(&info.Stream.ID, &info.Version, &at); err != nil {
			return nil, err
		}
		info.UpdatedAt = fromMicros(at)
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
	err := scanRecord(s.reader(ctx).QueryRowContext(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = ?`, int64(position)), &rec)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Record{}, store.ErrUnknownPosition
	}
	return rec, err
}

// LoadFromSnapshot implements store.Store.
func (s *Store) LoadFromSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64, onSnapshot func(store.Snapshot) bool) iter.Seq2[store.Record, error] {
	return func(yield func(store.Record, error) bool) {
		var after uint64
		snap, ok, err := s.LoadSnapshot(ctx, stream, stateVersion, upTo)
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		if ok && onSnapshot(snap) {
			after = snap.Version
		}
		r := store.Range{After: after, DataOnly: true, ReuseData: true}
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

// LoadSnapshot implements store.Store.
func (s *Store) LoadSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, error) {
	var snap store.Snapshot
	err := s.reader(ctx).QueryRowContext(ctx, `
		SELECT version, data FROM urdr_snapshots
		WHERE stream_type = ? AND stream_id = ? AND state_version = ? AND (? = 0 OR version <= ?)`,
		stream.Type, stream.ID, stateVersion, int64(upTo), int64(upTo)).Scan(&snap.Version, &snap.Data)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Snapshot{}, false, nil
	}
	return snap, err == nil, err
}

// SaveSnapshot implements store.Store.
func (s *Store) SaveSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, snap store.Snapshot) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `
			INSERT INTO urdr_snapshots (stream_type, stream_id, state_version, version, data)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (stream_type, stream_id, state_version) DO UPDATE
			SET version = excluded.version, data = excluded.data
			WHERE excluded.version > urdr_snapshots.version`,
			stream.Type, stream.ID, stateVersion, int64(snap.Version), snap.Data)
		return err
	})
}

// Append implements store.Store.
func (s *Store) Append(ctx context.Context, a store.Append, inline store.Inline) ([]store.Record, error) {
	var records []store.Record
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		records = nil
		// Every stream written in one statement, those with no event too.
		q := `SELECT EXISTS (SELECT 1 FROM urdr_deleted WHERE (stream_type, stream_id) IN (VALUES ` +
			strings.TrimSuffix(strings.Repeat(`(?, ?), `, len(a.Writes)), `, `) + `))`
		args := make([]any, 0, 2*len(a.Writes))
		for _, w := range a.Writes {
			args = append(args, w.Stream.Type, w.Stream.ID)
		}
		var deleted bool
		if err := s.on(tx).QueryRowContext(ctx, q, args...).Scan(&deleted); err != nil {
			return err
		}
		if deleted {
			return store.ErrDeleted
		}
		if a.Outcome != nil {
			if err := reserve(ctx, s.on(tx), *a.Outcome, a.Retention); err != nil {
				return err
			}
		}
		at := now()
		for _, w := range a.Writes {
			for i, e := range w.Events {
				records = append(records, store.Record{Stream: w.Stream, Version: w.Expected + uint64(i) + 1, Data: e.Data, Decoded: e.Decoded, Case: e.Case,
					TraceContext: a.TraceContext, Metadata: a.Metadata, RecordedAt: fromMicros(at)})
			}
		}
		// In the order of the writes, so that the positions grow in it.
		for from := 0; from < len(records); from += insertBatch {
			if err := s.insert(ctx, tx, records[from:min(from+insertBatch, len(records))], at); err != nil {
				return err
			}
		}
		if err := inline.Run(ctx, tx, records); err != nil {
			return err
		}
		if len(records) > 0 {
			s.announce(ctx, coord.NoticeEvents)
		}
		if a.Outcome != nil {
			versions := make([]store.StreamVersion, len(a.Writes))
			for i, w := range a.Writes {
				versions[i] = store.StreamVersion{Stream: w.Stream, Version: w.Expected + uint64(len(w.Events))}
			}
			others, err := encodeOthers(versions)
			if err != nil {
				return err
			}
			var position uint64
			if len(records) > 0 {
				position = records[len(records)-1].Position
			}
			_, err = s.on(tx).ExecContext(ctx, `UPDATE urdr_commands SET version = ?, position = ?, others = ? WHERE key = ?`,
				int64(versions[0].Version), int64(position), others, a.Outcome.Key)
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// insertBatch is how many events one statement inserts at most, which
// keeps it within SQLite's limit on a statement's variables.
const insertBatch = 500

// insert inserts the records' events in their order, in one statement,
// setting their positions.
func (s *Store) insert(ctx context.Context, tx *sql.Tx, records []store.Record, at int64) error {
	var b strings.Builder
	b.WriteString(`INSERT INTO urdr_events (stream_type, stream_id, version, event, data, recorded_at, trace_context,
		command, run_id, caused_by, correlation_id, actor) VALUES `)
	args := make([]any, 0, 12*len(records))
	for i, r := range records {
		if i > 0 {
			b.WriteString(`, `)
		}
		b.WriteString(`(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
		m := r.Metadata
		args = append(args, r.Stream.Type, r.Stream.ID, int64(r.Version), r.Case, r.Data, at, r.TraceContext,
			m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor)
	}
	b.WriteString(` RETURNING stream_type, stream_id, version, position`)
	rows, err := s.on(tx).QueryContext(ctx, b.String(), args...)
	if err != nil {
		return insertError(err)
	}
	defer func() { _ = rows.Close() }()
	// RETURNING gives the rows in no order it promises.
	byVersion := make(map[store.StreamRef]map[uint64]*store.Record, 2)
	for i := range records {
		r := &records[i]
		if byVersion[r.Stream] == nil {
			byVersion[r.Stream] = map[uint64]*store.Record{}
		}
		byVersion[r.Stream][r.Version] = r
	}
	n := 0
	for rows.Next() {
		var ref store.StreamRef
		var version, position int64
		if err := rows.Scan(&ref.Type, &ref.ID, &version, &position); err != nil {
			return err
		}
		r := byVersion[ref][uint64(version)]
		if r == nil {
			return fmt.Errorf("sqlite: an insert returned version %d of %s", version, ref)
		}
		r.Position = uint64(position)
		n++
	}
	if err := rows.Err(); err != nil {
		return insertError(err)
	}
	if n != len(records) {
		return fmt.Errorf("sqlite: an insert of %d events returned %d", len(records), n)
	}
	return nil
}

// insertError is ErrVersionConflict for a version taken.
func insertError(err error) error {
	if isConstraint(err, "urdr_events.") {
		return store.ErrVersionConflict
	}
	return err
}

// other is how a command's streams after its first are stored.
type other struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version uint64 `json:"version"`
}

func encodeOthers(streams []store.StreamVersion) (string, error) {
	others := []other{}
	for _, s := range streams[1:] {
		others = append(others, other{Type: s.Stream.Type, ID: s.Stream.ID, Version: s.Version})
	}
	data, err := json.Marshal(others)
	return string(data), err
}

// Delete implements store.Store.
func (s *Store) Delete(ctx context.Context, stream store.StreamRef, followers []string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var last int64
		if err := s.on(tx).QueryRowContext(ctx, `SELECT coalesce(max(position), 0) FROM urdr_events WHERE stream_type = ? AND stream_id = ?`,
			stream.Type, stream.ID).Scan(&last); err != nil {
			return err
		}
		if last > 0 {
			for _, name := range followers {
				var position int64
				err := s.on(tx).QueryRowContext(ctx, `SELECT position FROM urdr_projections WHERE name = ?`, name).Scan(&position)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				if position < last {
					return store.ErrBehind
				}
			}
		}
		if _, err := s.on(tx).ExecContext(ctx, `INSERT INTO urdr_deleted (stream_type, stream_id, deleted_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`,
			stream.Type, stream.ID, now()); err != nil {
			return err
		}
		for _, q := range []string{
			`DELETE FROM urdr_steps WHERE position IN (SELECT position FROM urdr_events WHERE stream_type = ? AND stream_id = ?)`,
			`DELETE FROM urdr_events WHERE stream_type = ? AND stream_id = ?`,
			`DELETE FROM urdr_snapshots WHERE stream_type = ? AND stream_id = ?`,
		} {
			if _, err := s.on(tx).ExecContext(ctx, q, stream.Type, stream.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

// Reject implements store.Store.
func (s *Store) Reject(ctx context.Context, o store.Outcome, retention time.Duration) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return reserve(ctx, s.on(tx), o, retention)
	})
}

// reserve records an outcome, replacing an expired one with the same key,
// in one statement.
func reserve(ctx context.Context, q querier, o store.Outcome, retention time.Duration) error {
	others, err := encodeOthers(o.Streams)
	if err != nil {
		return err
	}
	first := o.Streams[0]
	at := now()
	res, err := q.ExecContext(ctx, `
		INSERT INTO urdr_commands (key, stream_type, stream_id, command, version, position, rejection, others, recorded_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (key) DO UPDATE SET stream_type = excluded.stream_type, stream_id = excluded.stream_id,
			command = excluded.command, version = excluded.version, position = excluded.position,
			rejection = excluded.rejection, others = excluded.others, recorded_at = excluded.recorded_at
		WHERE ? > 0 AND urdr_commands.recorded_at < ?`,
		o.Key, first.Stream.Type, first.Stream.ID, o.Command, int64(first.Version), int64(o.Position), o.Rejection, others, at,
		retention.Microseconds(), at-retention.Microseconds())
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return store.ErrDuplicateCommand
	}
	return err
}

// Outcome implements store.Store.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	o := store.Outcome{Key: key}
	var first store.StreamVersion
	var others string
	err := s.reader(ctx).QueryRowContext(ctx, `
		SELECT stream_type, stream_id, command, version, position, rejection, others FROM urdr_commands
		WHERE key = ? AND (? = 0 OR recorded_at >= ?)`,
		key, retention.Microseconds(), now()-retention.Microseconds()).
		Scan(&first.Stream.Type, &first.Stream.ID, &o.Command, &first.Version, &o.Position, &o.Rejection, &others)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Outcome{}, false, nil
	}
	if err != nil {
		return store.Outcome{}, false, err
	}
	var rest []other
	if err := json.Unmarshal([]byte(others), &rest); err != nil {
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
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_commands WHERE recorded_at < ?`, now()-retention.Microseconds())
		return err
	})
}
