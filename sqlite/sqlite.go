// Package sqlite is urdr's SQLite adapter, for an application that runs as
// one process with its database in a file: no server to run, and the
// application's tables in the same file. It uses modernc.org/sqlite, which
// needs no cgo.
//
// Every transaction begins IMMEDIATE, so write transactions do not overlap:
// events are stored, and read, in the order of their positions. Changes are
// announced within the process; changes another process makes to the file
// are noticed by polling, so one process per file is the intended use.
package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"iter"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sqlite3 "modernc.org/sqlite"
	sqlite3lib "modernc.org/sqlite/lib"

	"github.com/mashiro/urdr/internal/sqlmigration"
	"github.com/mashiro/urdr/store"
)

//go:embed schema.sql
var schema string

// Store stores urdr's events in a SQLite database.
type Store struct {
	db    *sql.DB
	stmts stmts

	mu        sync.Mutex
	listeners map[*listener]struct{}
	// locks are the reactors' locks in this process (React), each a
	// channel holding one token while taken.
	locks map[string]chan struct{}
	// savepoints numbers the savepoints of nested transactions.
	savepoints atomic.Int64
}

var _ store.Store = (*Store)(nil)

// Option configures Open.
type Option func(*options)

type options struct {
	existing bool
}

// WithExisting makes Open open the file only if it exists: a connection
// fails rather than create it.
func WithExisting() Option {
	return func(o *options) { o.existing = true }
}

// Open opens (or creates) the SQLite database in the file, in WAL mode and
// waiting for locks rather than failing.
func Open(path string, opts ...Option) (*Store, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "busy_timeout(10000)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Set("_txlock", "immediate")
	if o.existing {
		q.Set("mode", "rw")
	}
	db, err := sql.Open("sqlite", fileURI(path)+"?"+q.Encode())
	if err != nil {
		return nil, err
	}
	return &Store{db: db, stmts: stmts{db: db, m: map[string]*sql.Stmt{}}, listeners: map[*listener]struct{}{}, locks: map[string]chan struct{}{}}, nil
}

// fileURI is the SQLite URI of the file at path: what SQLite would read
// as the end of the path or an escape is escaped.
func fileURI(path string) string {
	return "file:" + strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(path)
}

// DB is the database, for the application's queries and migrations. Its
// transactions begin IMMEDIATE too.
func (s *Store) DB() *sql.DB {
	return s.db
}

// Close closes the database.
func (s *Store) Close() error {
	s.stmts.close()
	return s.db.Close()
}

// now is the time stored for "now", in Unix microseconds.
func now() int64 { return time.Now().UnixMicro() }

func micros(t time.Time) int64 { return t.UnixMicro() }

func fromMicros(us int64) time.Time { return time.UnixMicro(us) }

// Migrate implements store.Store.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		var oldOutcomes bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('urdr_commands') WHERE name = 'code')`).Scan(&oldOutcomes); err != nil {
			return err
		}
		if oldOutcomes {
			if err := sqlmigration.Rejections(ctx, tx, "BLOB"); err != nil {
				return err
			}
		}
		var timers bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('urdr_schedule') WHERE name = 'timer')`).Scan(&timers); err != nil {
			return err
		}
		if !timers {
			if _, err := tx.ExecContext(ctx, `ALTER TABLE urdr_schedule ADD COLUMN timer TEXT`); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS urdr_schedule_timer ON urdr_schedule (timer)`); err != nil {
			return err
		}
		if also == nil {
			return nil
		}
		return also(ctx, tx)
	})
}

// recordColumns are the columns scanRecord reads, in its order.
const recordColumns = `position, stream_type, stream_id, version, recorded_at, data, event, trace_context,
	command, run_id, caused_by, correlation_id, actor`

func scanRecord(rows interface{ Scan(...any) error }, r *store.Record) error {
	sc := newRecordScanner()
	err := sc.scan(rows)
	*r = sc.rec
	return err
}

// recordScanner scans rows of recordColumns into one record. Made once for
// the rows of a query, it hands Scan the same pointers for each row rather
// than new ones that escape to the heap, and reads the integers as int64s,
// which database/sql would otherwise convert to uint64 through a string.
type recordScanner struct {
	rec                             store.Record
	position, version, at, causedBy int64
	args                            []any
}

func newRecordScanner() *recordScanner {
	sc := &recordScanner{}
	r, m := &sc.rec, &sc.rec.Metadata
	sc.args = []any{&sc.position, &r.Stream.Type, &r.Stream.ID, &sc.version, &sc.at, &r.Data, &r.Case,
		&r.TraceContext, &m.Command, &m.RunID, &sc.causedBy, &m.CorrelationID, &m.Actor}
	return sc
}

// scan reads the row into the scanner's record.
func (sc *recordScanner) scan(rows interface{ Scan(...any) error }) error {
	if err := rows.Scan(sc.args...); err != nil {
		return err
	}
	sc.rec.Position, sc.rec.Version, sc.rec.Metadata.CausedBy = uint64(sc.position), uint64(sc.version), uint64(sc.causedBy)
	sc.rec.RecordedAt = fromMicros(sc.at)
	return nil
}

// querier runs statements: the store's database or a transaction, prepared
// (Store.on).
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// queryRecords reads the records a query selects: up to limit of them, or
// all of them when limit is 0 or less.
func queryRecords(ctx context.Context, q querier, limit int, query string, args ...any) ([]store.Record, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	sc := newRecordScanner()
	for (limit <= 0 || len(records) < limit) && rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, err
		}
		records = append(records, sc.rec)
	}
	return records, rows.Err()
}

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
func (s *Store) Append(ctx context.Context, a store.Append, inline func(context.Context, *sql.Tx, []store.Record) error) ([]store.Record, error) {
	var records []store.Record
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		records = nil
		for _, w := range a.Writes {
			var deleted bool
			if err := s.on(tx).QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_deleted WHERE stream_type = ? AND stream_id = ?)`,
				w.Stream.Type, w.Stream.ID).Scan(&deleted); err != nil {
				return err
			}
			if deleted {
				return store.ErrDeleted
			}
		}
		if a.Outcome != nil {
			if err := reserve(ctx, s.on(tx), *a.Outcome, a.Retention); err != nil {
				return err
			}
		}
		m := a.Metadata
		at := now()
		var position uint64
		for _, w := range a.Writes {
			for i, e := range w.Events {
				r := store.Record{Stream: w.Stream, Version: w.Expected + uint64(i) + 1, Data: e.Data, Case: e.Case,
					TraceContext: a.TraceContext, Metadata: m, RecordedAt: fromMicros(at)}
				err := s.on(tx).QueryRowContext(ctx, `
					INSERT INTO urdr_events (stream_type, stream_id, version, event, data, recorded_at, trace_context,
						command, run_id, caused_by, correlation_id, actor)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING position`,
					w.Stream.Type, w.Stream.ID, int64(r.Version), e.Case, e.Data, at, a.TraceContext,
					m.Command, m.RunID, int64(m.CausedBy), m.CorrelationID, m.Actor).Scan(&r.Position)
				if isConstraint(err, "urdr_events.") {
					return store.ErrVersionConflict
				}
				if err != nil {
					return err
				}
				records = append(records, r)
				position = r.Position
			}
		}
		if err := inline(ctx, tx, records); err != nil {
			return err
		}
		if len(records) > 0 {
			s.announce(ctx, store.NoticeEvents)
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

// reserve records an outcome, replacing an expired one with the same key.
func reserve(ctx context.Context, q querier, o store.Outcome, retention time.Duration) error {
	if retention > 0 {
		if _, err := q.ExecContext(ctx, `DELETE FROM urdr_commands WHERE key = ? AND recorded_at < ?`,
			o.Key, now()-retention.Microseconds()); err != nil {
			return err
		}
	}
	others, err := encodeOthers(o.Streams)
	if err != nil {
		return err
	}
	first := o.Streams[0]
	_, err = q.ExecContext(ctx, `
		INSERT INTO urdr_commands (key, stream_type, stream_id, command, version, position, rejection, others, recorded_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		o.Key, first.Stream.Type, first.Stream.ID, o.Command, int64(first.Version), int64(o.Position), o.Rejection, others, now())
	if isConstraint(err, "urdr_commands.key") {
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

// IsUniqueViolation implements store.Store.
func (s *Store) IsUniqueViolation(err error) bool {
	return isConstraint(err, "")
}

// IsTransient implements store.Store: the database is busy or locked.
func (s *Store) IsTransient(err error) bool {
	var se *sqlite3.Error
	if !errors.As(err, &se) {
		return false
	}
	switch se.Code() & 0xff {
	case sqlite3lib.SQLITE_BUSY, sqlite3lib.SQLITE_LOCKED:
		return true
	}
	return false
}

// isConstraint reports whether err is a unique or primary key violation, on
// a column whose "table.column" name starts with on unless it is empty.
func isConstraint(err error, on string) bool {
	var se *sqlite3.Error
	if !errors.As(err, &se) {
		return false
	}
	if se.Code() != sqlite3lib.SQLITE_CONSTRAINT_UNIQUE && se.Code() != sqlite3lib.SQLITE_CONSTRAINT_PRIMARYKEY {
		return false
	}
	return on == "" || strings.Contains(se.Error(), "failed: "+on)
}

// Advance implements store.Store. Positions are in commit order, so reading
// after the projection's position never passes over an event, and none is
// ever held back.
func (s *Store) Advance(ctx context.Context, projection string, limit int, apply func(context.Context, *sql.Tx, []store.Record) error) (int, bool, error) {
	// Checked first without the write lock: wakeups with nothing to read
	// are common (every poll after a write), and the lock is the
	// database's only one.
	if behind, err := s.behind(ctx, projection); err != nil || !behind {
		return 0, false, err
	}
	var n int
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		position, err := projectionPosition(ctx, s.on(tx), projection)
		if err != nil {
			return err
		}
		records, err := queryRecords(ctx, s.on(tx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position > ? ORDER BY position`+limitTo(limit),
			position)
		if err != nil {
			return err
		}
		n = len(records)
		if n == 0 {
			return nil
		}
		if err := apply(ctx, tx, records); err != nil {
			return err
		}
		s.announce(ctx, store.NoticeAdvanced)
		return s.setPosition(ctx, tx, projection, records[n-1].Position)
	})
	return n, false, err
}

// React implements store.Store. The events are read, and react runs,
// outside any transaction, so that a long reaction does not hold the one
// write lock. It is exclusive within the process; another process on the
// same file (not the intended use) may react to the same events, and then
// only the first to finish moves the position, since it moves only from
// where it was read (what the reactions wrote is kept either way).
func (s *Store) React(ctx context.Context, reactor string, limit int, react store.ReactFunc) (read, done int, held bool, err error) {
	unlock, err := s.lock(ctx, reactor)
	if err != nil {
		return 0, 0, false, err
	}
	defer unlock()
	from, err := projectionPosition(ctx, s.reader(ctx), reactor)
	if err != nil {
		return 0, 0, false, err
	}
	records, err := queryRecords(ctx, s.reader(ctx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position > ? ORDER BY position`+limitTo(limit),
		from)
	if err != nil {
		return 0, 0, false, err
	}
	read = len(records)
	for done < read {
		n, write, rerr := react(ctx, records[done:])
		if n == 0 {
			return read, done, false, rerr
		}
		moved := false
		// Recorded even when ctx ends, as the process stops: the reactions
		// are done.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
		err := s.inTx(rctx, func(ctx context.Context, tx *sql.Tx) error {
			if write != nil {
				if err := write(ctx, tx); err != nil {
					return err
				}
			}
			at, err := projectionPosition(ctx, s.on(tx), reactor)
			if err != nil {
				return err
			}
			if at != from {
				moved = true // another process reacted to them meanwhile
				return nil
			}
			from = int64(records[done+n-1].Position)
			return s.setPosition(ctx, tx, reactor, records[done+n-1].Position)
		})
		cancel()
		if err != nil {
			return read, done, false, err
		}
		if moved {
			return read, done, false, rerr
		}
		done += n
		if rerr != nil {
			return read, done, false, rerr
		}
	}
	return read, done, false, nil
}

// RetryReaction implements store.Store.
func (s *Store) RetryReaction(ctx context.Context, name string, position uint64, react store.RetryFunc) error {
	unlock, err := s.lock(ctx, name)
	if err != nil {
		return err
	}
	defer unlock()
	var skipped bool
	if err := s.reader(ctx).QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_skipped WHERE name = ? AND position = ?)`,
		name, int64(position)).Scan(&skipped); err != nil {
		return err
	}
	if !skipped {
		return store.ErrNotSkipped
	}
	records, err := queryRecords(ctx, s.reader(ctx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position = ?`, int64(position))
	if err != nil {
		return err
	}
	var write func(context.Context, *sql.Tx) error
	if len(records) > 0 { // else its stream was deleted: nothing is left to react to
		if write, err = react(ctx, records[0]); err != nil {
			return err
		}
	}
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = ? AND position = ?`, name, int64(position)); err != nil {
			return err
		}
		if write == nil {
			return nil
		}
		return write(ctx, tx)
	})
}

// lock takes the named reactor's lock in this process, waiting no longer
// than ctx, and returns what releases it.
func (s *Store) lock(ctx context.Context, name string) (func(), error) {
	s.mu.Lock()
	l, ok := s.locks[name]
	if !ok {
		l = make(chan struct{}, 1)
		s.locks[name] = l
	}
	s.mu.Unlock()
	select {
	case l <- struct{}{}:
		return func() { <-l }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// behind reports whether there are events after the projection's position.
func (s *Store) behind(ctx context.Context, projection string) (bool, error) {
	var behind bool
	err := s.reader(ctx).QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM urdr_events
		WHERE position > coalesce((SELECT position FROM urdr_projections WHERE name = ?), 0))`, projection).Scan(&behind)
	return behind, err
}

func projectionPosition(ctx context.Context, q querier, name string) (int64, error) {
	var position int64
	err := q.QueryRowContext(ctx, `SELECT position FROM urdr_projections WHERE name = ?`, name).Scan(&position)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return position, err
}

// setPosition records a projection's or reactor's position, forgetting its
// failure at or before it, and announcing NoticeResumed when that failure
// had stopped it, so that the processes stopped on it go on.
func (s *Store) setPosition(ctx context.Context, tx *sql.Tx, name string, position uint64) error {
	rows, err := s.on(tx).QueryContext(ctx, `DELETE FROM urdr_failures WHERE name = ? AND position <= ? RETURNING stopped`, name, int64(position))
	if err != nil {
		return err
	}
	var stopped bool
	for rows.Next() {
		var st bool
		if err := rows.Scan(&st); err != nil {
			_ = rows.Close()
			return err
		}
		stopped = stopped || st
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if stopped {
		s.announce(ctx, store.NoticeResumed)
	}
	_, err = s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_projections (name, position) VALUES (?, ?)
		ON CONFLICT (name) DO UPDATE SET position = excluded.position`, name, int64(position))
	return err
}

// lastPosition is the highest position ever given to an event, deleted or
// not.
func lastPosition(ctx context.Context, q querier) (uint64, error) {
	var last int64
	err := q.QueryRowContext(ctx, `SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'urdr_events'), 0)`).Scan(&last)
	return uint64(last), err
}

// Reached implements store.Store.
func (s *Store) Reached(ctx context.Context, projection string, position uint64) (bool, error) {
	last, err := lastPosition(ctx, s.reader(ctx))
	if err != nil {
		return false, err
	}
	if position == 0 || position > last {
		return false, store.ErrUnknownPosition
	}
	at, err := projectionPosition(ctx, s.reader(ctx), projection)
	return uint64(at) >= position, err
}

// ReadAfter implements store.Store.
func (s *Store) ReadAfter(ctx context.Context, position uint64, limit int) ([]store.Record, bool, error) {
	if position > 0 {
		last, err := lastPosition(ctx, s.reader(ctx))
		if err != nil {
			return nil, false, err
		}
		if position > last {
			return nil, false, store.ErrUnknownPosition
		}
	}
	records, err := queryRecords(ctx, s.reader(ctx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position > ? ORDER BY position`+limitTo(limit),
		int64(position))
	return records, false, err
}

// ReadLatest implements store.Store.
func (s *Store) ReadLatest(ctx context.Context, limit int) ([]store.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	// The limit is applied while reading, as Load's is.
	records, err := queryRecords(ctx, s.reader(ctx), limit, `SELECT `+recordColumns+` FROM urdr_events ORDER BY position DESC`)
	slices.Reverse(records)
	return records, err
}

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error {
	_, err := s.on(tx).ExecContext(ctx, `INSERT INTO urdr_skipped (name, position, error, recorded_at) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		name, int64(position), reason, now())
	return err
}

// Skipped implements store.Store.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `SELECT position, error, recorded_at FROM urdr_skipped WHERE name = ? ORDER BY position`, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var skipped []store.Skipped
	for rows.Next() {
		var sk store.Skipped
		var at int64
		if err := rows.Scan(&sk.Position, &sk.Error, &at); err != nil {
			return nil, err
		}
		sk.RecordedAt = fromMicros(at)
		skipped = append(skipped, sk)
	}
	return skipped, rows.Err()
}

// Retry implements store.Store.
func (s *Store) Retry(ctx context.Context, name string, position uint64, apply func(context.Context, *sql.Tx, store.Record) error) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = ? AND position = ?`, name, int64(position))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotSkipped
		}
		records, err := queryRecords(ctx, s.on(tx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position = ?`, int64(position))
		if err != nil {
			return err
		}
		s.announce(ctx, store.NoticeAdvanced)
		if len(records) == 0 {
			return nil // its stream was deleted: nothing is left to apply
		}
		return apply(ctx, tx, records[0])
	})
}

// Reset implements store.Store.
func (s *Store) Reset(ctx context.Context, projection string, reset func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := reset(ctx, tx); err != nil {
			return err
		}
		for _, q := range []string{`DELETE FROM urdr_projections WHERE name = ?`, `DELETE FROM urdr_skipped WHERE name = ?`,
			`DELETE FROM urdr_failures WHERE name = ?`} {
			if _, err := s.on(tx).ExecContext(ctx, q, projection); err != nil {
				return err
			}
		}
		s.announce(ctx, store.NoticeEvents)
		s.announce(ctx, store.NoticeResumed)
		return nil
	})
}

// failureColumns are the columns scanFailure reads, in its order.
const failureColumns = `name, position, error, stopped, since, updated_at`

func scanFailure(row interface{ Scan(...any) error }, f *store.Failure) error {
	var since, updated int64
	err := row.Scan(&f.Name, &f.Position, &f.Error, &f.Stopped, &since, &updated)
	f.Since, f.UpdatedAt = fromMicros(since), fromMicros(updated)
	return err
}

// ReportFailure implements store.Store.
func (s *Store) ReportFailure(ctx context.Context, f store.Failure) (store.Failure, error) {
	var out store.Failure
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		// Only for an event still ahead, and for a stop, the next one read:
		// another process may have passed it, or reset the projection,
		// since this one failed on it.
		at := now()
		err := scanFailure(s.on(tx).QueryRowContext(ctx, `
			INSERT INTO urdr_failures (name, position, error, stopped, since, updated_at)
			SELECT ?1, ?2, ?3, ?4, ?5, ?5
			FROM (SELECT coalesce((SELECT position FROM urdr_projections WHERE name = ?1), 0) AS position) p
			WHERE ?2 = 0 OR ?2 > p.position AND EXISTS (SELECT 1 FROM urdr_events WHERE position = ?2)
				AND (NOT ?4 OR NOT EXISTS (SELECT 1 FROM urdr_events WHERE position > p.position AND position < ?2))
			ON CONFLICT (name) DO UPDATE SET
				since = CASE WHEN urdr_failures.position = excluded.position THEN urdr_failures.since ELSE excluded.since END,
				position = excluded.position, error = excluded.error, stopped = excluded.stopped, updated_at = excluded.updated_at
			WHERE excluded.stopped OR NOT urdr_failures.stopped
			RETURNING `+failureColumns, f.Name, int64(f.Position), f.Error, f.Stopped, at), &out)
		if errors.Is(err, sql.ErrNoRows) {
			out = store.Failure{}
			return nil
		}
		return err
	})
	return out, err
}

// Failures implements store.Store.
func (s *Store) Failures(ctx context.Context) ([]store.Failure, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `SELECT `+failureColumns+` FROM urdr_failures ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var failures []store.Failure
	for rows.Next() {
		var f store.Failure
		if err := scanFailure(rows, &f); err != nil {
			return nil, err
		}
		failures = append(failures, f)
	}
	return failures, rows.Err()
}

// Resume implements store.Store.
func (s *Store) Resume(ctx context.Context, projection, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var at int64
		err := s.on(tx).QueryRowContext(ctx, `DELETE FROM urdr_failures WHERE name = ? AND stopped RETURNING position`, projection).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestResume, projection, uint64(at), actor); err != nil {
			return err
		}
		s.announce(ctx, store.NoticeResumed)
		return nil
	})
}

// recordDone records a request that succeeded as it was made.
func recordDone(ctx context.Context, q querier, kind store.RequestKind, name string, position uint64, actor string) error {
	at := now()
	_, err := q.ExecContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, requested_at, finished_at) VALUES (?, ?, ?, ?, ?, ?)`,
		string(kind), name, int64(position), actor, at, at)
	return err
}

// SkipFailed implements store.Store.
func (s *Store) SkipFailed(ctx context.Context, projection string, position uint64, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var at uint64
		var reason string
		err := s.on(tx).QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = ?`, projection).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		from, err := projectionPosition(ctx, s.on(tx), projection)
		if err != nil {
			return err
		}
		var next int64
		err = s.on(tx).QueryRowContext(ctx, `SELECT position FROM urdr_events WHERE position > ? ORDER BY position LIMIT 1`, from).Scan(&next)
		if errors.Is(err, sql.ErrNoRows) || err == nil && uint64(next) != at {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, projection, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestSkipFailed, projection, at, actor); err != nil {
			return err
		}
		s.announce(ctx, store.NoticeAdvanced)
		s.announce(ctx, store.NoticeResumed)
		return s.setPosition(ctx, tx, projection, at)
	})
}

// SkipReaction implements store.Store. It waits for a reaction of the
// partition in progress in this process only: a reaction in another
// process (urdr admin on the same file) that succeeds as the skip commits
// leaves the event listed as skipped although it was reacted to.
func (s *Store) SkipReaction(ctx context.Context, reactor, partition string, position uint64, actor string) error {
	// Waits for a reaction in progress, which may pass the event.
	unlock, err := s.lock(ctx, partition)
	if err != nil {
		return err
	}
	defer unlock()
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var at uint64
		var reason string
		err := s.on(tx).QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = ?`, partition).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		from, err := projectionPosition(ctx, s.on(tx), partition)
		if err != nil {
			return err
		}
		var exists bool
		if err := s.on(tx).QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_events WHERE position = ?)`, int64(at)).Scan(&exists); err != nil {
			return err
		}
		if !exists || int64(at) <= from {
			return store.ErrNotFailing
		}
		if err := s.Skip(ctx, tx, reactor, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, s.on(tx), store.RequestSkipFailed, partition, at, actor); err != nil {
			return err
		}
		s.announce(ctx, store.NoticeResumed)
		return s.setPosition(ctx, tx, partition, at)
	})
}

// replayBatch is how many events Replay reads at a time.
const replayBatch = 1000

// ProjectionVersion implements store.Store.
func (s *Store) ProjectionVersion(ctx context.Context, tx *sql.Tx, projection string) (store.ProjectionVersion, bool, error) {
	var v store.ProjectionVersion
	err := s.on(tx).QueryRowContext(ctx, `SELECT version, digest FROM urdr_projection_versions WHERE name = ?1`, projection).Scan(&v.Version, &v.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ProjectionVersion{}, false, nil
	}
	return v, err == nil, err
}

// SetProjectionVersion implements store.Store.
func (s *Store) SetProjectionVersion(ctx context.Context, tx *sql.Tx, projection string, v store.ProjectionVersion) error {
	_, err := s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_projection_versions (name, version, digest) VALUES (?1, ?2, ?3)
		ON CONFLICT (name) DO UPDATE SET version = excluded.version, digest = excluded.digest`,
		projection, v.Version, v.Digest)
	return err
}

// Replay implements store.Store. Its transaction is a write transaction, so
// appends wait for it.
func (s *Store) Replay(ctx context.Context, _ string, types []string, reset func(context.Context, *sql.Tx) error, apply func(context.Context, *sql.Tx, []store.Record) error) error {
	typeList, err := json.Marshal(types)
	if err != nil {
		return err
	}
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := reset(ctx, tx); err != nil {
			return err
		}
		var position uint64
		for {
			records, err := queryRecords(ctx, s.on(tx), 0, `
				SELECT `+recordColumns+` FROM urdr_events
				WHERE stream_type IN (SELECT value FROM json_each(?)) AND position > ?
				ORDER BY position`+limitTo(replayBatch), string(typeList), int64(position))
			if err != nil {
				return err
			}
			if len(records) == 0 {
				return nil
			}
			if err := apply(ctx, tx, records); err != nil {
				return err
			}
			position = records[len(records)-1].Position
		}
	})
}

// Schedule implements store.Store.
func (s *Store) Schedule(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error { return s.schedule(ctx, tx, sc, "") })
}

// ChangeTimer implements store.Store.
func (s *Store) ChangeTimer(ctx context.Context, tx *sql.Tx, c store.TimerChange) error {
	res, err := s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_timers (timer, position) VALUES (?, ?)
		ON CONFLICT (timer) DO UPDATE SET position = excluded.position
		WHERE urdr_timers.position < excluded.position`,
		c.Timer, int64(c.Position))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE timer = ?`, c.Timer); err != nil {
		return err
	}
	if c.Schedule == nil {
		return nil
	}
	return s.schedule(ctx, tx, *c.Schedule, c.Timer)
}

// schedule records a command under the timer, or under none when timer is
// empty, and announces it.
func (s *Store) schedule(ctx context.Context, tx *sql.Tx, sc store.Scheduled, timer string) error {
	_, err := s.on(tx).ExecContext(ctx, `
		INSERT INTO urdr_schedule (key, command, data, due_at, trace_context, caused_by, correlation_id, actor, timer)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''))
		ON CONFLICT (key) DO NOTHING`, sc.Key, sc.Command, sc.Data, micros(sc.Due), sc.TraceContext,
		int64(sc.Origin.CausedBy), sc.Origin.CorrelationID, sc.Origin.Actor, timer)
	if err == nil {
		s.announce(ctx, store.NoticeScheduled)
	}
	return err
}

// claim is how long Due keeps the commands it returns from another Due.
const claim = time.Minute

// Due implements store.Store.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	var due []store.Scheduled
	next := time.Duration(-1)
	// Checked first without the write lock, as in Advance.
	var earliest sql.NullInt64
	if err := s.reader(ctx).QueryRowContext(ctx, `SELECT min(coalesce(retry_at, due_at)) FROM urdr_schedule`).Scan(&earliest); err != nil {
		return nil, 0, err
	}
	if t := now(); !earliest.Valid || earliest.Int64 > t {
		if earliest.Valid {
			next = time.Duration(earliest.Int64-t) * time.Microsecond
		}
		return nil, next, nil
	}
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		t := now()
		rows, err := s.on(tx).QueryContext(ctx, `
			UPDATE urdr_schedule SET retry_at = ?
			WHERE key IN (SELECT key FROM urdr_schedule WHERE coalesce(retry_at, due_at) <= ? ORDER BY coalesce(retry_at, due_at)`+limitTo(limit)+`)
			RETURNING key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, retry_at`,
			t+claim.Microseconds(), t)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var sc store.Scheduled
			var at, claimed int64
			if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &at, &sc.TraceContext,
				&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &claimed); err != nil {
				return err
			}
			sc.Due, sc.Claim = fromMicros(at), fromMicros(claimed)
			due = append(due, sc)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		slices.SortFunc(due, func(a, b store.Scheduled) int { return a.Due.Compare(b.Due) })
		var earliest sql.NullInt64
		if err := s.on(tx).QueryRowContext(ctx, `SELECT min(coalesce(retry_at, due_at)) FROM urdr_schedule WHERE coalesce(retry_at, due_at) > ?`,
			t).Scan(&earliest); err != nil {
			return err
		}
		if earliest.Valid {
			next = time.Duration(earliest.Int64-t) * time.Microsecond
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return due, next, nil
}

// Unschedule implements store.Store.
func (s *Store) Unschedule(ctx context.Context, key string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = ?`, key)
		return err
	})
}

// Schedules implements store.Store.
func (s *Store) Schedules(ctx context.Context, f store.ScheduleFilter) ([]store.Scheduled, error) {
	limit := -1
	if f.Limit > 0 {
		limit = f.Limit
	}
	var after int64
	if !f.After.Next.IsZero() {
		after = f.After.Next.UnixMicro()
	}
	rows, err := s.reader(ctx).QueryContext(ctx, `
		SELECT key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, coalesce(retry_at, due_at), attempts
		FROM urdr_schedule
		WHERE (?1 = '' OR command = ?1) AND (?3 = '' OR (coalesce(retry_at, due_at), key) > (?2, ?3))
		AND (?5 = '' OR substr(timer, 1, length(?5)) = ?5)
		ORDER BY coalesce(retry_at, due_at), key LIMIT ?4`, f.Command, after, f.After.Key, limit, reactorTimers(f.Reactor))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []store.Scheduled
	for rows.Next() {
		var sc store.Scheduled
		var due, next int64
		if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &due, &sc.TraceContext,
			&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &next, &sc.Attempts); err != nil {
			return nil, err
		}
		sc.Due, sc.Next = fromMicros(due), fromMicros(next)
		out = append(out, sc)
	}
	return out, rows.Err()
}

// reactorTimers is what the names of the reactor's timers begin with, or
// empty for no reactor.
func reactorTimers(reactor string) string {
	if reactor == "" {
		return ""
	}
	return store.TimerPrefix(reactor)
}

// CancelScheduled implements store.Store.
func (s *Store) CancelScheduled(ctx context.Context, key, actor string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = ?`, key)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotScheduled
		}
		return recordDone(ctx, s.on(tx), store.RequestUnschedule, key, 0, actor)
	})
}

// PutOff implements store.Store. The delay doubles from a second up to an
// hour.
func (s *Store) PutOff(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var attempts int
		if err := s.on(tx).QueryRowContext(ctx, `SELECT attempts FROM urdr_schedule WHERE key = ? AND retry_at = ?`,
			sc.Key, micros(sc.Claim)).Scan(&attempts); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		delay := min(time.Second<<min(attempts, 12), time.Hour)
		_, err := s.on(tx).ExecContext(ctx, `UPDATE urdr_schedule SET attempts = attempts + 1, retry_at = ? WHERE key = ?`,
			now()+delay.Microseconds(), sc.Key)
		return err
	})
}

// Done implements store.Store.
func (s *Store) Done(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = ? AND retry_at = ?`, sc.Key, micros(sc.Claim))
		return err
	})
}

// Seed implements store.Store.
func (s *Store) Seed(ctx context.Context, reactor string, current []string) error {
	list, err := json.Marshal(current)
	if err != nil {
		return err
	}
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var before []string
		var stored string
		err := s.on(tx).QueryRowContext(ctx, `SELECT partitions FROM urdr_reactors WHERE name = ?`, reactor).Scan(&stored)
		if err == nil {
			err = json.Unmarshal([]byte(stored), &before)
		}
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Recorded before reactors' names were: every earlier name.
			rows, err := s.on(tx).QueryContext(ctx, `
				SELECT name FROM urdr_projections WHERE name = ?1 OR substr(name, 1, length(?1) + 1) = ?1 || '#'`, reactor)
			if err != nil {
				return err
			}
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					_ = rows.Close()
					return err
				}
				before = append(before, name)
			}
			if err := rows.Close(); err != nil {
				return err
			}
		case err != nil:
			return err
		case slices.Equal(before, current):
			return nil
		}
		before = slices.DeleteFunc(before, func(name string) bool { return slices.Contains(current, name) })
		earlier, err := json.Marshal(before)
		if err != nil {
			return err
		}
		if _, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_failures WHERE name IN (SELECT value FROM json_each(?))`, string(earlier)); err != nil {
			return err
		}
		// A current name goes on from the earliest of the names before,
		// unless it is already further on (a stale position, from when the
		// reactor last had these names, is moved up).
		if _, err := s.on(tx).ExecContext(ctx, `
			INSERT INTO urdr_projections (name, position)
			SELECT c.value, e.position FROM json_each(?2) c
			CROSS JOIN (SELECT min(position) AS position FROM urdr_projections WHERE name IN (SELECT value FROM json_each(?1))) e
			WHERE e.position IS NOT NULL
			ON CONFLICT (name) DO UPDATE SET position = excluded.position WHERE urdr_projections.position < excluded.position`,
			string(earlier), string(list)); err != nil {
			return err
		}
		_, err = s.on(tx).ExecContext(ctx, `
			INSERT INTO urdr_reactors (name, partitions) VALUES (?, ?)
			ON CONFLICT (name) DO UPDATE SET partitions = excluded.partitions`, reactor, string(list))
		return err
	})
}

// Register implements store.Store.
func (s *Store) Register(ctx context.Context, entries []store.RegistryEntry) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		at := now()
		for _, e := range entries {
			if _, err := s.on(tx).ExecContext(ctx, `
				INSERT INTO urdr_registry (kind, name, digest, data, version, first_seen_at, last_seen_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
				ON CONFLICT (kind, name, digest) DO UPDATE SET version = excluded.version, last_seen_at = excluded.last_seen_at`,
				string(e.Kind), e.Name, e.Digest, e.Data, e.Version, at); err != nil {
				return err
			}
		}
		return nil
	})
}

// Registry implements store.Store.
func (s *Store) Registry(ctx context.Context) ([]store.RegistryEntry, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `
		SELECT kind, name, digest, version, first_seen_at, last_seen_at
		FROM urdr_registry
		ORDER BY kind, name, first_seen_at, digest`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []store.RegistryEntry
	for rows.Next() {
		var e store.RegistryEntry
		var first, last int64
		if err := rows.Scan(&e.Kind, &e.Name, &e.Digest, &e.Version, &first, &last); err != nil {
			return nil, err
		}
		e.FirstSeenAt, e.LastSeenAt = fromMicros(first), fromMicros(last)
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// RegistryData implements store.Store.
func (s *Store) RegistryData(ctx context.Context, entries []store.RegistryEntry) error {
	for i, e := range entries {
		if err := s.reader(ctx).QueryRowContext(ctx, `SELECT data FROM urdr_registry WHERE kind = ?1 AND name = ?2 AND digest = ?3`,
			string(e.Kind), e.Name, e.Digest).Scan(&entries[i].Data); err != nil {
			return err
		}
	}
	return nil
}

// requestColumns are the columns scanRequest reads, in its order.
const requestColumns = `id, kind, name, position, actor, requested_at, claimed_until, claims, finished_at, canceled, error`

// requestPending and requestExpired are whether an unfinished request is
// pending or expired at ?1, with the expiry ?2 and claims ?3.
const (
	requestPending = `(claimed_until IS NULL AND requested_at > ?1 - ?2 OR claimed_until <= ?1 AND claims < ?3)`
	requestExpired = `(claimed_until IS NULL AND requested_at <= ?1 - ?2 OR claimed_until <= ?1 AND claims >= ?3)`
)

// scanRequest reads a request, judging by the clock at whether it is
// running or expired.
func scanRequest(row interface{ Scan(...any) error }, at int64) (store.Request, error) {
	var r store.Request
	var requested int64
	var claimed, finished sql.NullInt64
	var claims int
	var canceled bool
	var failure sql.NullString
	if err := row.Scan(&r.ID, &r.Kind, &r.Name, &r.Position, &r.Actor, &requested, &claimed, &claims, &finished, &canceled, &failure); err != nil {
		return r, err
	}
	r.RequestedAt, r.Error = fromMicros(requested), failure.String
	if finished.Valid {
		r.FinishedAt = fromMicros(finished.Int64)
	}
	switch {
	case finished.Valid && canceled:
		r.State = store.RequestCanceled
	case finished.Valid && failure.Valid:
		r.State = store.RequestFailed
	case finished.Valid:
		r.State = store.RequestSucceeded
	case claimed.Valid && claimed.Int64 > at:
		r.State = store.RequestRunning
	case !claimed.Valid && requested <= at-store.RequestExpiry.Microseconds(), claimed.Valid && claims >= store.RequestClaims:
		r.State = store.RequestExpired
	default:
		r.State = store.RequestPending
	}
	return r, nil
}

// Request implements store.Store.
func (s *Store) Request(ctx context.Context, r store.Request) (uint64, error) {
	var id uint64
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := s.on(tx).QueryRowContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, requested_at) VALUES (?, ?, ?, ?, ?) RETURNING id`,
			string(r.Kind), r.Name, int64(r.Position), r.Actor, now()).Scan(&id); err != nil {
			return err
		}
		s.announce(ctx, store.NoticeRequested)
		return nil
	})
	return id, err
}

// ClaimRequests implements store.Store.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	var out []store.Request
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		names, err := json.Marshal(names)
		if err != nil {
			return err
		}
		at := now()
		rows, err := s.on(tx).QueryContext(ctx, `
			UPDATE urdr_requests SET claimed_until = ?1 + ?4, claims = claims + 1
			WHERE id IN (
				SELECT id FROM urdr_requests
				WHERE finished_at IS NULL AND name IN (SELECT value FROM json_each(?5)) AND `+requestPending+`
				ORDER BY id`+limitTo(limit)+`)
			RETURNING `+requestColumns, at, store.RequestExpiry.Microseconds(), store.RequestClaims,
			store.RequestClaim.Microseconds(), string(names))
		if err != nil {
			return err
		}
		out, err = requests(rows, at)
		return err
	})
	slices.SortFunc(out, func(a, b store.Request) int { return cmp.Compare(a.ID, b.ID) })
	return out, err
}

// ExtendRequest implements store.Store.
func (s *Store) ExtendRequest(ctx context.Context, id uint64) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `UPDATE urdr_requests SET claimed_until = ? WHERE id = ? AND finished_at IS NULL`,
			now()+store.RequestClaim.Microseconds(), int64(id))
		return err
	})
}

// FinishRequest implements store.Store.
func (s *Store) FinishRequest(ctx context.Context, id uint64, failure string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		// Over a cancel made while its claim had run out, since it ran
		// anyway.
		_, err := s.on(tx).ExecContext(ctx, `
			UPDATE urdr_requests SET finished_at = ?, canceled = 0, error = nullif(?, '')
			WHERE id = ? AND (finished_at IS NULL OR canceled AND claimed_until IS NOT NULL)`,
			now(), failure, int64(id))
		return err
	})
}

// CancelRequest implements store.Store.
func (s *Store) CancelRequest(ctx context.Context, id uint64) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		at := now()
		res, err := s.on(tx).ExecContext(ctx, `
			UPDATE urdr_requests SET finished_at = ?1, canceled = 1
			WHERE id = ?4 AND finished_at IS NULL AND `+requestPending,
			at, store.RequestExpiry.Microseconds(), store.RequestClaims, int64(id))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotPending
		}
		return nil
	})
}

// Requests implements store.Store.
func (s *Store) Requests(ctx context.Context, f store.RequestFilter) ([]store.Request, error) {
	limit := -1
	if f.Limit > 0 {
		limit = f.Limit
	}
	at := now()
	rows, err := s.reader(ctx).QueryContext(ctx, `
		SELECT `+requestColumns+` FROM urdr_requests
		WHERE (?4 = 0 OR id = ?4) AND (?5 = '' OR name = ?5) AND (?6 = 0 OR id < ?6)
			AND (NOT ?8 OR finished_at IS NULL AND NOT `+requestExpired+`)
		ORDER BY id DESC LIMIT ?7`, at, store.RequestExpiry.Microseconds(), store.RequestClaims,
		int64(f.ID), f.Name, int64(f.Before), limit, f.Open)
	if err != nil {
		return nil, err
	}
	return requests(rows, at)
}

// PurgeRequests implements store.Store.
func (s *Store) PurgeRequests(ctx context.Context, age time.Duration) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		at := now()
		_, err := s.on(tx).ExecContext(ctx, `
			DELETE FROM urdr_requests
			WHERE requested_at < ?1 - ?4 AND (finished_at IS NOT NULL OR `+requestExpired+`)`,
			at, store.RequestExpiry.Microseconds(), store.RequestClaims, age.Microseconds())
		return err
	})
}

// requests reads the rows as requests and closes them.
func requests(rows *sql.Rows, at int64) ([]store.Request, error) {
	defer func() { _ = rows.Close() }()
	var out []store.Request
	for rows.Next() {
		r, err := scanRequest(rows, at)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Progress implements store.Store.
func (s *Store) Progress(ctx context.Context, name string) (store.Progress, error) {
	position, err := projectionPosition(ctx, s.reader(ctx), name)
	if err != nil {
		return store.Progress{}, err
	}
	p := store.Progress{Position: uint64(position)}
	var oldest sql.NullInt64
	if err := s.reader(ctx).QueryRowContext(ctx, `SELECT count(*), min(recorded_at) FROM urdr_events WHERE position > ?`, position).
		Scan(&p.Behind, &oldest); err != nil {
		return store.Progress{}, err
	}
	if oldest.Valid {
		p.Oldest = fromMicros(oldest.Int64)
	}
	return p, nil
}

// Overdue implements store.Store.
func (s *Store) Overdue(ctx context.Context) (int, error) {
	var n int
	err := s.reader(ctx).QueryRowContext(ctx, `SELECT count(*) FROM urdr_schedule WHERE due_at <= ?`, now()).Scan(&n)
	return n, err
}

// Activity implements store.Store.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var a store.Activity
	db := s.reader(ctx)
	var head int64
	if err := db.QueryRowContext(ctx, `SELECT coalesce(max(position), 0) FROM urdr_events`).Scan(&head); err != nil {
		return a, err
	}
	a.Head = uint64(head)
	from := head - int64(limit)
	if err := db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT recorded_at >= ? FROM urdr_events WHERE position <= ? ORDER BY position DESC LIMIT 1), 0)`,
		micros(since), from).Scan(&a.Partial); err != nil {
		return a, err
	}
	rows, err := db.QueryContext(ctx, `
		SELECT (recorded_at - ?) / ?, stream_type, event, count(*)
		FROM urdr_events WHERE position > ? AND position <= ? AND recorded_at >= ?
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, micros(since), bucket.Microseconds(), from, head, micros(since))
	if err != nil {
		return a, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var c store.ActivityCount
		if err := rows.Scan(&c.Bucket, &c.StreamType, &c.Event, &c.Count); err != nil {
			return a, err
		}
		a.Counts = append(a.Counts, c)
	}
	return a, rows.Err()
}

// pollInterval is how often Listen checks for changes another process made.
const pollInterval = 200 * time.Millisecond

// Listen implements store.Store: changes in this process are announced as
// they are made; another process's changes to the file, on the next poll.
func (s *Store) Listen(ctx context.Context, notify func(store.Notice)) error {
	l := &listener{signal: make(chan struct{}, 1)}
	s.mu.Lock()
	s.listeners[l] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.listeners, l)
		s.mu.Unlock()
	}()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	version := func() (int64, error) {
		var v int64
		err := conn.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&v)
		return v, err
	}
	seen, err := version()
	if err != nil {
		return err
	}
	notify(store.NoticeListening)
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.signal:
			for _, n := range l.take() {
				notify(n)
			}
		case <-tick.C:
			v, err := version()
			if err != nil {
				return err
			}
			if v != seen {
				// Any connection's commit changes it, this process's
				// too; what wakes up checks without the write lock
				// whether there is anything to do.
				seen = v
				notify(store.NoticeListening) // anything may have changed
			}
		}
	}
}

// announce tells this process's listeners what changed, once the
// transaction in ctx (if any) has committed.
func (s *Store) announce(ctx context.Context, n store.Notice) {
	if st := s.stateFrom(ctx); st != nil {
		st.notices = append(st.notices, n)
		return
	}
	s.broadcast(n)
}

func (s *Store) broadcast(n store.Notice) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for l := range s.listeners {
		l.add(n)
	}
}

// listener is a Listen call's pending notices: repeats of a notice not yet
// taken are one notice.
type listener struct {
	signal  chan struct{}
	mu      sync.Mutex
	pending []store.Notice
}

func (l *listener) add(n store.Notice) {
	l.mu.Lock()
	if !slices.Contains(l.pending, n) {
		l.pending = append(l.pending, n)
	}
	l.mu.Unlock()
	select {
	case l.signal <- struct{}{}:
	default: // already signalled
	}
}

func (l *listener) take() []store.Notice {
	l.mu.Lock()
	defer l.mu.Unlock()
	pending := l.pending
	l.pending = nil
	return pending
}

// Purge implements store.Store.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_commands WHERE recorded_at < ?`, now()-retention.Microseconds())
		return err
	})
}

// txState is the transaction a call runs in, passed on in its context: a
// reaction's commands, run with the reaction's context, join its
// transaction rather than wait for it to end, since SQLite has one writer
// at a time.
type txState struct {
	// store is the store whose transaction it is: another store's
	// transaction in a context is not this one's.
	store *Store
	tx    *sql.Tx
	// notices are announced once the transaction commits.
	notices []store.Notice
}

type txKey struct{}

func (s *Store) stateFrom(ctx context.Context) *txState {
	st, _ := ctx.Value(txKey{}).(*txState)
	if st == nil || st.store != s {
		return nil
	}
	return st
}

// reader returns what to read with: the transaction in ctx, which may hold
// writes not yet committed, or the database. The transaction's reads are
// not prepared: an application may read through it from several
// goroutines at once, and a prepared statement is one cursor on its
// connection.
func (s *Store) reader(ctx context.Context) querier {
	if st := s.stateFrom(ctx); st != nil {
		return st.tx
	}
	return s.on(nil)
}

// inTx runs fn in a transaction, or in a savepoint of the transaction in
// ctx, and passes fn a context carrying it.
func (s *Store) inTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx) error) error {
	if st := s.stateFrom(ctx); st != nil {
		name := "urdr_" + strconv.FormatInt(s.savepoints.Add(1), 10)
		if _, err := st.tx.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
			return err
		}
		if err := fn(ctx, st.tx); err != nil {
			_, _ = st.tx.ExecContext(ctx, "ROLLBACK TO "+name)
			_, _ = st.tx.ExecContext(ctx, "RELEASE "+name)
			return err
		}
		_, err := st.tx.ExecContext(ctx, "RELEASE "+name)
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	st := &txState{store: s, tx: tx}
	// Rolled back when fn fails or panics: application code runs in it
	// (projections, ExecuteWith), and the transaction holds the write lock.
	done := false
	defer func() {
		if !done {
			_ = tx.Rollback()
		}
	}()
	if err := fn(context.WithValue(ctx, txKey{}, st), tx); err != nil {
		return err
	}
	done = true
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, n := range st.notices {
		s.broadcast(n)
	}
	return nil
}
