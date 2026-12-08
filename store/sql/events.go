package sql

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
	"strings"
	"time"

	"github.com/mashiro/urdr/store"
)

// Load implements store.Store.
func (s *Store) Load(ctx context.Context, stream store.StreamRef, r store.Range) iter.Seq2[store.Record, error] {
	return func(yield func(store.Record, error) bool) {
		if r.After > math.MaxInt64 {
			return
		}
		columns := recordColumns
		if r.DataOnly {
			columns = `version, data`
		}
		// Only the conditions the range has, so that each is an index
		// condition.
		q := `SELECT ` + columns + ` FROM urdr_events WHERE stream_type = ? AND stream_id = ? AND version > ?`
		args := []any{stream.Type, stream.ID, int64(r.After)}
		if r.Before > 0 && r.Before <= math.MaxInt64 {
			q += ` AND version < ?`
			args = append(args, int64(r.Before))
		}
		q += ` ORDER BY version`
		if r.Newest {
			q += ` DESC`
		}
		if r.Limit > 0 {
			q += ` LIMIT ?`
			args = append(args, r.Limit)
		}
		rows, err := s.query(ctx, s.db, q, args...)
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

// Streams implements store.Store. It reads the first event of each
// stream by the index on first_id, which holds the stream's id on that
// event alone, in the ids' byte order (the dialect's schema makes the
// ids compare so), and the stream's last event from the end of its
// versions' index: ordered by the index's columns, so that the database
// reads it backwards and stops at the first row.
func (s *Store) Streams(ctx context.Context, f store.StreamFilter) ([]store.StreamInfo, error) {
	q := `
		SELECT e.first_id, l.version, l.recorded_at FROM urdr_events e
		JOIN LATERAL (
			SELECT x.version, x.recorded_at FROM urdr_events x
			WHERE x.stream_type = e.stream_type AND x.stream_id = e.first_id
			ORDER BY x.stream_type DESC, x.stream_id DESC, x.version DESC LIMIT 1) l ON TRUE
		WHERE e.stream_type = ?`
	args := []any{f.Type}
	from, inclusive, to := f.Bounds()
	switch {
	case from == "":
		q += ` AND e.first_id IS NOT NULL`
	case inclusive:
		args = append(args, from)
		q += ` AND e.first_id >= ?`
	default:
		args = append(args, from)
		q += ` AND e.first_id > ?`
	}
	if to != "" {
		args = append(args, to)
		q += ` AND e.first_id < ?`
	}
	q += ` ORDER BY e.first_id`
	if f.Limit > 0 {
		args = append(args, f.Limit)
		q += ` LIMIT ?`
	}
	rows, err := s.query(ctx, s.db, q, args...)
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
	if position > math.MaxInt64 {
		return store.Record{}, store.ErrUnknownPosition
	}
	rec, err := s.event(ctx, s.db, position)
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
	q := `SELECT version, data FROM urdr_snapshots WHERE stream_type = ? AND stream_id = ? AND state_version = ?`
	args := []any{stream.Type, stream.ID, stateVersion}
	if upTo > 0 && upTo <= math.MaxInt64 {
		q += ` AND version <= ?`
		args = append(args, int64(upTo))
	}
	var snap store.Snapshot
	err := s.row(ctx, s.db, q, args...).Scan(&snap.Version, &snap.Data)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Snapshot{}, false, nil
	}
	return snap, err == nil, err
}

// SaveSnapshot implements store.Store.
func (s *Store) SaveSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, snap store.Snapshot) error {
	n, err := s.exec(ctx, s.db, `
		UPDATE urdr_snapshots SET version = ?, data = ?
		WHERE stream_type = ? AND stream_id = ? AND state_version = ? AND version < ?`,
		int64(snap.Version), snap.Data, stream.Type, stream.ID, stateVersion, int64(snap.Version))
	if err != nil || n > 0 {
		return err
	}
	// None stored, or a later one, which the insert leaves as it is.
	_, err = s.exec(ctx, s.db, s.d.InsertIgnore(`
		INSERT INTO urdr_snapshots (stream_type, stream_id, state_version, version, data) VALUES (?, ?, ?, ?, ?)`),
		stream.Type, stream.ID, stateVersion, int64(snap.Version), snap.Data)
	return err
}

// Append implements store.Store.
//
// Its transaction takes the barrier first (enter), which Delete and
// Replay close, then reserves the outcome, so that a concurrent repeat of
// the command waits for this one and finds the key taken, and inserts
// each stream's events: two appends to a stream at the same version meet
// in the unique index of the stream's versions. The events are sequenced
// once it has committed.
func (s *Store) Append(ctx context.Context, a store.Append, inline store.Inline) ([]store.Record, error) {
	// Inserted in one order whatever the command's order, so that two
	// commands on the same streams do not deadlock on each other's
	// versions.
	order := make([]int, len(a.Writes))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		return cmp.Or(cmp.Compare(a.Writes[i].Stream.Type, a.Writes[j].Stream.Type), cmp.Compare(a.Writes[i].Stream.ID, a.Writes[j].Stream.ID))
	})
	versions := make([]store.StreamVersion, len(a.Writes))
	for i, w := range a.Writes {
		versions[i] = store.StreamVersion{Stream: w.Stream, Version: w.Expected + uint64(len(w.Events))}
	}
	var records []store.Record
	for deadlocks := 0; ; {
		err := s.inTx(ctx, func(tx *sql.Tx) error {
			records = nil
			if err := s.enter(ctx, tx); err != nil {
				return err
			}
			if a.Outcome != nil {
				o := *a.Outcome
				o.Streams = versions
				if err := s.reserve(ctx, tx, o, a.Retention); err != nil {
					return err
				}
			}
			written := make([][]store.Record, len(a.Writes))
			for _, w := range order {
				rs, err := s.insertEvents(ctx, tx, a.Writes[w], a.TraceContext, a.Metadata)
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
			if len(records) > 0 {
				s.state(tx).appended = true
			}
			if err := inline.Run(ctx, tx, records); err != nil {
				return err
			}
			if a.Outcome == nil || position == 0 {
				return nil
			}
			_, err := s.exec(ctx, tx, `UPDATE urdr_commands SET position = ? WHERE command_key = ?`, int64(position), a.Outcome.Key)
			return err
		})
		if errors.Is(err, errGated) {
			// A Delete or Replay holds appends back: wait for it to end.
			if err := s.awaitGate(ctx); err != nil {
				return nil, err
			}
			continue
		}
		if err != nil && s.d.IsDeadlock(err) && deadlocks < appendDeadlocks && ctx.Err() == nil {
			// Appends to a stream at one version wait for each other in
			// the unique index, and the database may end such a wait by
			// rolling one back: again finds the version taken, or free.
			deadlocks++
			continue
		}
		if err != nil {
			return nil, err
		}
		return records, nil
	}
}

// appendDeadlocks is how many times Append runs its transaction again
// after the database rolled it back to end a deadlock.
const appendDeadlocks = 10

// eventColumns are the columns insertEvents writes.
const eventColumns = `stream_type, stream_id, version, event, data, recorded_at, trace_context,
	command, run_id, caused_by, correlation_id, actor`

// insertEvents inserts a write's events, unless its stream was deleted
// (ErrDeleted): the transaction holds the barrier, so no Delete commits
// between the check and the insert.
func (s *Store) insertEvents(ctx context.Context, tx *sql.Tx, w store.Write, trace string, m store.Metadata) ([]store.Record, error) {
	const deleted = `SELECT 1 FROM urdr_deleted WHERE stream_type = ? AND stream_id = ?`
	if len(w.Events) == 0 {
		var n int
		if err := s.row(ctx, tx, `SELECT count(*) FROM urdr_deleted WHERE stream_type = ? AND stream_id = ?`,
			w.Stream.Type, w.Stream.ID).Scan(&n); err != nil {
			return nil, err
		}
		if n > 0 {
			return nil, store.ErrDeleted
		}
		return nil, nil
	}
	records := make([]store.Record, len(w.Events))
	for i, e := range w.Events {
		records[i] = store.Record{Stream: w.Stream, Version: w.Expected + uint64(i) + 1, Data: e.Data, Decoded: e.Decoded, Case: e.Case,
			TraceContext: trace, Metadata: m}
	}
	// By this process's clock, so that the events need not be read back.
	at := time.Now().UnixMicro()
	for i := range records {
		records[i].RecordedAt = fromMicros(at)
	}
	if len(records) == 1 {
		// One statement checks and inserts.
		r := &records[0]
		id, n, err := s.d.Insert(ctx, tx, s.q(`
			INSERT INTO urdr_events (`+eventColumns+`)
			SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (`+deleted+`)`), "position",
			w.Stream.Type, w.Stream.ID, int64(r.Version), r.Case, r.Data, at, trace,
			m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor, w.Stream.Type, w.Stream.ID)
		switch {
		case err != nil && s.d.IsUniqueViolation(err):
			return nil, store.ErrVersionConflict
		case err != nil:
			return nil, err
		case n == 0:
			return nil, store.ErrDeleted
		}
		r.Position = uint64(id)
		return records, nil
	}
	// Several rows in one statement, then their positions read back by
	// their versions (the keys of one statement's rows need not be
	// consecutive) with whether the stream was deleted (a row of version
	// 0), which no Delete changes while the transaction holds the
	// barrier: a deleted stream's events are inserted, and rolled back.
	var b strings.Builder
	b.WriteString(`INSERT INTO urdr_events (` + eventColumns + `) VALUES `)
	args := make([]any, 0, 12*len(records))
	for i, r := range records {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(`(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
		args = append(args, w.Stream.Type, w.Stream.ID, int64(r.Version), r.Case, r.Data, at, trace,
			m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor)
	}
	if _, err := s.exec(ctx, tx, b.String(), args...); err != nil {
		if s.d.IsUniqueViolation(err) {
			return nil, store.ErrVersionConflict
		}
		return nil, err
	}
	rows, err := s.query(ctx, tx, `
		SELECT version, position FROM urdr_events
		WHERE stream_type = ? AND stream_id = ? AND version > ? AND version <= ?
		UNION ALL SELECT 0, 0 FROM urdr_deleted WHERE stream_type = ? AND stream_id = ?`,
		w.Stream.Type, w.Stream.ID, int64(w.Expected), int64(w.Expected)+int64(len(records)), w.Stream.Type, w.Stream.ID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		var version, position int64
		if err := rows.Scan(&version, &position); err != nil {
			return nil, err
		}
		if version == 0 {
			return nil, store.ErrDeleted
		}
		i := int(uint64(version) - w.Expected - 1)
		if i < 0 || i >= len(records) {
			return nil, fmt.Errorf("store/sql: read back version %d of %s", version, w.Stream)
		}
		records[i].Position = uint64(position)
		n++
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if n != len(records) {
		return nil, fmt.Errorf("store/sql: read back %d of the %d events inserted into %s", n, len(records), w.Stream)
	}
	return records, nil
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

// Delete implements store.Store. It holds appends back while it runs, so
// that the stream's events are all sequenced when it compares them with
// the followers, and none is appended to it meanwhile.
func (s *Store) Delete(ctx context.Context, stream store.StreamRef, followers []string) error {
	return s.gated(ctx, func(tx *sql.Tx) error {
		var last int64
		if err := s.row(ctx, tx, `SELECT coalesce(max(seq), 0) FROM urdr_events WHERE stream_type = ? AND stream_id = ?`,
			stream.Type, stream.ID).Scan(&last); err != nil {
			return err
		}
		followers := slices.Compact(slices.Sorted(slices.Values(followers)))
		if last > 0 && len(followers) > 0 {
			var passed int
			if err := s.row(ctx, tx, `SELECT count(*) FROM urdr_projections WHERE name IN (`+placeholders(len(followers))+`) AND seq >= ?`,
				append(anys(followers), last)...).Scan(&passed); err != nil {
				return err
			}
			if passed < len(followers) {
				return store.ErrBehind
			}
		}
		if _, err := s.exec(ctx, tx, s.d.InsertIgnore(`INSERT INTO urdr_deleted (stream_type, stream_id, deleted_at) VALUES (?, ?, `+s.now()+`)`),
			stream.Type, stream.ID); err != nil {
			return err
		}
		for _, q := range []string{
			`INSERT INTO urdr_gone (position, seq) SELECT position, seq FROM urdr_events WHERE stream_type = ? AND stream_id = ?`,
			`DELETE FROM urdr_steps WHERE position IN (SELECT position FROM urdr_events WHERE stream_type = ? AND stream_id = ?)`,
			`DELETE FROM urdr_events WHERE stream_type = ? AND stream_id = ?`,
			`DELETE FROM urdr_snapshots WHERE stream_type = ? AND stream_id = ?`,
		} {
			if _, err := s.exec(ctx, tx, q, stream.Type, stream.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

// Reject implements store.Store.
func (s *Store) Reject(ctx context.Context, o store.Outcome, retention time.Duration) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		return s.reserve(ctx, tx, o, retention)
	})
}

// reserve records an outcome, replacing one older than the retention
// with the same key: ErrDuplicateCommand when the key is taken. Unless
// the key is taken, that is one statement, which waits for a transaction
// recording the key at once and then finds it taken, or free if that
// transaction rolled back.
func (s *Store) reserve(ctx context.Context, tx *sql.Tx, o store.Outcome, retention time.Duration) error {
	others, err := encodeOthers(o.Streams)
	if err != nil {
		return err
	}
	first := o.Streams[0]
	insert := func() (bool, error) {
		n, err := s.exec(ctx, tx, s.d.InsertIgnore(`
			INSERT INTO urdr_commands (command_key, stream_type, stream_id, command, version, position, rejection, others, recorded_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, `+s.now()+`)`),
			o.Key, first.Stream.Type, first.Stream.ID, o.Command, int64(first.Version), int64(o.Position), o.Rejection, others)
		return n > 0, err
	}
	recorded, err := insert()
	if err != nil || recorded {
		return err
	}
	if retention > 0 {
		// The key is taken: by an outcome older than the retention, which
		// gives way.
		n, err := s.exec(ctx, tx, `DELETE FROM urdr_commands WHERE command_key = ? AND recorded_at < `+s.now()+` - ?`,
			o.Key, retention.Microseconds())
		if err != nil {
			return err
		}
		if n > 0 {
			if recorded, err = insert(); err != nil || recorded {
				return err
			}
		}
	}
	return store.ErrDuplicateCommand
}

// Outcome implements store.Store.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	q := `SELECT stream_type, stream_id, command, version, position, rejection, others FROM urdr_commands WHERE command_key = ?`
	args := []any{key}
	if retention > 0 {
		q += ` AND recorded_at >= ` + s.now() + ` - ?`
		args = append(args, retention.Microseconds())
	}
	o := store.Outcome{Key: key}
	var first store.StreamVersion
	var others string
	err := s.row(ctx, s.db, q, args...).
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
	_, err := s.exec(ctx, s.db, `DELETE FROM urdr_commands WHERE recorded_at < `+s.now()+` - ?`, retention.Microseconds())
	return err
}
