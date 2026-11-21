// Package postgres is urdr's PostgreSQL adapter, on a pgx pool: it listens
// for notifications on a pgx connection, and gives projections and queries a
// database/sql view of the same pool.
package postgres

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/internal/sqlmigration"
	"github.com/mashiro/urdr/store"
)

//go:embed schema.sql
var schema string

// channel is the LISTEN/NOTIFY channel; its payloads say what changed.
const (
	channel          = "urdr"
	payloadEvents    = "events"
	payloadAdvanced  = "advanced"
	payloadSchedule  = "schedule"
	payloadResumed   = "resumed"
	payloadRequested = "requested"
)

// Store stores urdr's events in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
	db   *sql.DB
}

var _ store.Store = (*Store)(nil)

// New returns a Store on the database.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, db: stdlib.OpenDBFromPool(pool)}
}

// DB is a database/sql view of the store's pool, for the application's
// queries and migrations.
func (s *Store) DB() *sql.DB {
	return s.db
}

// Migrate implements store.Store.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Concurrent CREATE ... IF NOT EXISTS can still collide.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('urdr:migrate', 0))`); err != nil {
			return err
		}
		if err := migrateSchema(ctx, tx); err != nil {
			return err
		}
		if err := checkTxIDs(ctx, tx); err != nil {
			return err
		}
		var oldOutcomes bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'urdr_commands' AND column_name = 'code')`).Scan(&oldOutcomes); err != nil {
			return err
		}
		if oldOutcomes {
			if err := sqlmigration.Rejections(ctx, tx, "bytea"); err != nil {
				return err
			}
		}
		if also == nil {
			return nil
		}
		return also(ctx, tx)
	})
}

// schemaDigest identifies schema.sql, recorded in urdr_schema once it is
// in place.
var schemaDigest = func() string {
	sum := sha256.Sum256([]byte(schema))
	return hex.EncodeToString(sum[:])
}()

// migrateSchema runs schema.sql unless the database recorded it already.
// Running it again would take locks that its statements take even when
// there is nothing to change (ALTER TABLE an exclusive one, CREATE INDEX
// one that conflicts with writing), which deadlock with the commands,
// timers and followers of the processes running meanwhile, as when one
// process of several restarts.
func migrateSchema(ctx context.Context, tx *sql.Tx) error {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('urdr_schema') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if exists {
		var current bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM urdr_schema WHERE digest = $1)`, schemaDigest).Scan(&current); err != nil || current {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_schema`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_schema (digest) VALUES ($1)`, schemaDigest)
	return err
}

// ErrTxIDsBehind is returned by Migrate when the database's transaction ids
// have not reached the ones its events and positions recorded, as after a
// logical dump (pg_dump) was restored into another cluster: readers order
// events by transaction id, so they would never read the events appended
// from then on. Restore a physical backup instead, or move the cluster's
// transaction id epoch past the recorded ones (pg_resetwal --epoch) before
// the application starts.
var ErrTxIDsBehind = errors.New("postgres: the database's transaction ids are behind the ones its events recorded")

// checkTxIDs returns ErrTxIDsBehind when an event, a deleted event's place
// or a position recorded a transaction id that the database has not
// reached: every committed one this statement sees is below its
// snapshot's xmax.
func checkTxIDs(ctx context.Context, tx *sql.Tx) error {
	var latest sql.NullString
	var behind bool
	err := tx.QueryRowContext(ctx, `
		SELECT latest::text, coalesce(latest >= pg_snapshot_xmax(pg_current_snapshot()), false) FROM (SELECT greatest(
			(SELECT tx_id FROM urdr_events ORDER BY tx_id DESC LIMIT 1),
			(SELECT tx_id FROM urdr_gone ORDER BY tx_id DESC LIMIT 1),
			(SELECT tx_id FROM urdr_projections ORDER BY tx_id DESC LIMIT 1)) AS latest) l`).Scan(&latest, &behind)
	if err != nil || !behind {
		return err
	}
	return fmt.Errorf("%w (%s is recorded): see Backing up and restoring in urdr's docs/OPERATIONS.md", ErrTxIDsBehind, latest.String)
}

// recordColumns are the columns scanRecord reads, in its order.
const recordColumns = `position, stream_type, stream_id, version, recorded_at, data, event, trace_context,
	command, run_id, caused_by, correlation_id, actor`

// scanRecord reads a row of recordColumns.
func scanRecord(rows interface{ Scan(...any) error }, r *store.Record) error {
	sc := newRecordScanner()
	err := sc.scan(rows)
	*r = sc.rec
	return err
}

// recordScanner scans rows of recordColumns, after any columns in before,
// into one record. Made once for the rows of a query, it hands Scan the
// same pointers for each row rather than new ones that escape to the heap,
// and reads the integers as int64s, which database/sql would otherwise
// convert to uint64 through a string.
type recordScanner struct {
	rec                         store.Record
	position, version, causedBy int64
	args                        []any
}

func newRecordScanner(before ...any) *recordScanner {
	sc := &recordScanner{}
	r, m := &sc.rec, &sc.rec.Metadata
	sc.args = append(before, &sc.position, &r.Stream.Type, &r.Stream.ID, &sc.version, &r.RecordedAt, &r.Data, &r.Case,
		&r.TraceContext, &m.Command, &m.RunID, &sc.causedBy, &m.CorrelationID, &m.Actor)
	return sc
}

// scan reads the row into the scanner's record.
func (sc *recordScanner) scan(rows interface{ Scan(...any) error }) error {
	if err := rows.Scan(sc.args...); err != nil {
		return err
	}
	sc.rec.Position, sc.rec.Version, sc.rec.Metadata.CausedBy = uint64(sc.position), uint64(sc.version), uint64(sc.causedBy)
	return nil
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
// and the notice of the events in one, with the outcome's reservation,
// each stream's events inserted with the check for its deletion, and the
// outcome's position recorded at the end.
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
		// Shared with other appends, exclusive with Delete. The listeners
		// hear of the events once the transaction commits, and not at all
		// if it rolls back.
		if a.Outcome == nil {
			if _, err := tx.ExecContext(ctx, `
				SELECT pg_advisory_xact_lock_shared(hashtextextended(l, 0)) FROM unnest($1::text[]) AS l
				UNION ALL SELECT pg_notify($2, $3) WHERE $4::boolean`, locks, channel, payloadEvents, notify); err != nil {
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
					SELECT pg_advisory_xact_lock_shared(hashtextextended(l, 0)) FROM unnest($10::text[]) AS l
					UNION ALL SELECT pg_notify($11, $12) WHERE $13::boolean)
				SELECT EXISTS (SELECT FROM reserved) FROM (SELECT count(*) FROM locked) AS done`,
				append(args, locks, channel, payloadEvents, notify)...).Scan(&reserved); err != nil {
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
		if len(records) > 0 {
			if err := inline(ctx, tx, records); err != nil {
				return err
			}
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

// IsUniqueViolation implements store.Store.
func (s *Store) IsUniqueViolation(err error) bool {
	return isUniqueViolation(err, "")
}

// IsTransient implements store.Store.
func (s *Store) IsTransient(err error) bool {
	if pgErr := new(pgconn.PgError); errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "08"), // connection exception
			pgErr.Code == "53300",                        // too many connections
			pgErr.Code == "40001", pgErr.Code == "40P01", // serialization failure, deadlock
			pgErr.Code == "57P01", pgErr.Code == "57P02", pgErr.Code == "57P03", // shutting down, starting up
			pgErr.Code == "55P03": // lock not available
			return true
		}
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || pgconn.SafeToRetry(err) || pgconn.Timeout(err) || errors.As(err, new(*pgconn.ConnectError)) {
		return true
	}
	// A connection lost mid-query: pgconn's own error (which says whether
	// it is safe to retry) around the I/O failure. An EOF or a network
	// error a handler gets from elsewhere is not the database's.
	var fromConn interface{ SafeToRetry() bool }
	var netErr net.Error
	return errors.As(err, &fromConn) && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &netErr))
}

// isUniqueViolation reports whether err is a unique violation, of the named
// constraint unless it is empty.
func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && (constraint == "" || pgErr.ConstraintName == constraint)
}

// Advance implements store.Store.
//
// Events are read in (tx_id, position) order, and only from transactions
// older than every transaction still running: an event's transaction may
// commit after one with a later position, and reading by position alone
// would pass it over.
func (s *Store) Advance(ctx context.Context, projection string, limit int, apply func(context.Context, *sql.Tx, []store.Record) error) (int, bool, error) {
	if ok, held, err := s.ahead(ctx, projection); err != nil || !ok {
		return 0, held, err
	}
	var n int
	var held bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// An advisory lock rather than a row lock: a row lock would give
		// this transaction an id before it reads, and hold back the events
		// of transactions that started after it.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		records, txIDs, h, err := readFollower(ctx, tx, projection, limit)
		if err != nil {
			return err
		}
		held = h
		n = len(records)
		if n == 0 {
			return nil
		}
		if err := apply(ctx, tx, records); err != nil {
			return err
		}
		return setFollower(ctx, tx, projection, txIDs[n-1], records[n-1].Position, true)
	})
	return n, held, err
}

// React implements store.Store. It holds the reactor's lock for the session
// rather than a transaction, on a connection of its own: nothing is open
// while react runs, so a reaction of any length neither holds back other
// transactions' events nor runs into idle_in_transaction_session_timeout.
// That needs a connection that stays the same server session, as LISTEN
// does: a pooler in transaction mode (PgBouncer's) is not supported.
func (s *Store) React(ctx context.Context, reactor string, limit int, react store.ReactFunc) (read, done int, held bool, err error) {
	if ok, held, err := s.ahead(ctx, reactor); err != nil || !ok {
		return 0, 0, held, err
	}
	err = s.withLock(ctx, reactor, func(conn *sql.Conn) error {
		records, txIDs, h, err := readFollower(ctx, conn, reactor, limit)
		if err != nil {
			return err
		}
		read, held = len(records), h
		// react goes on through the events it is not done with, without
		// reading them again.
		for done < read {
			n, write, rerr := react(ctx, records[done:])
			if n == 0 {
				return rerr
			}
			done += n
			// Reactors are not awaited, so their advancing is not
			// announced. With nothing else to write, the position needs no
			// transaction: it is one statement.
			txID, position := txIDs[done-1], records[done-1].Position
			// Recorded even when ctx ends, as the process stops: the
			// reactions are done.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), store.RecordTimeout)
			if write == nil {
				err = setFollower(rctx, conn, reactor, txID, position, false)
			} else {
				err = inConnTx(rctx, conn, func(tx *sql.Tx) error {
					if err := write(rctx, tx); err != nil {
						return err
					}
					return setFollower(rctx, tx, reactor, txID, position, false)
				})
			}
			cancel()
			if err != nil {
				done -= n
				return err
			}
			if rerr != nil {
				return rerr
			}
		}
		return nil
	})
	return read, done, held, err
}

// RetryReaction implements store.Store.
func (s *Store) RetryReaction(ctx context.Context, name string, position uint64, react store.RetryFunc) error {
	return s.withLock(ctx, name, func(conn *sql.Conn) error {
		var skipped bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM urdr_skipped WHERE name = $1 AND position = $2)`,
			name, int64(position)).Scan(&skipped); err != nil {
			return err
		}
		if !skipped {
			return store.ErrNotSkipped
		}
		var r store.Record
		err := scanRecord(conn.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = $1`, int64(position)), &r)
		var write func(context.Context, *sql.Tx) error
		switch {
		case errors.Is(err, sql.ErrNoRows): // its stream was deleted: nothing is left to react to
		case err != nil:
			return err
		default:
			if write, err = react(ctx, r); err != nil {
				return err
			}
		}
		return inConnTx(ctx, conn, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = $1 AND position = $2`, name, int64(position)); err != nil {
				return err
			}
			if write == nil {
				return nil
			}
			return write(ctx, tx)
		})
	})
}

// withLock runs fn on a connection of its own holding the named
// projection's or reactor's lock for the session.
func (s *Store) withLock(ctx context.Context, name string, fn func(*sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(`+followerLock+`)`, name); err != nil {
		// Cancelled, it may have taken the lock all the same.
		discard(conn)
		return err
	}
	defer func() {
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(`+followerLock+`)`, name); err != nil {
			discard(conn)
		}
	}()
	return fn(conn)
}

// discard closes a connection that may still hold a session lock, so that
// it does not go back to the pool.
func discard(conn *sql.Conn) {
	_ = conn.Raw(func(dc any) error {
		if c, ok := dc.(*stdlib.Conn); ok {
			_ = c.Conn().Close(context.Background())
		}
		return driver.ErrBadConn
	})
}

// inConnTx runs fn in a transaction on the connection.
func inConnTx(ctx context.Context, conn *sql.Conn, fn func(*sql.Tx) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// followerLock is the SQL naming the advisory lock of the projection or
// reactor named by $1.
const followerLock = `hashtextextended('urdr:projection:' || $1, 0)`

// ahead reports whether there is an event to read after the projection's
// or reactor's position, and whether events are held back, in one
// statement outside a transaction: a follower is woken by every commit
// and often has nothing to read, which then costs neither a transaction
// nor its lock.
func (s *Store) ahead(ctx context.Context, name string) (bool, bool, error) {
	records, _, held, err := readFollower(ctx, s.db, name, 1)
	return len(records) > 0, held, err
}

// readFollower reads up to limit events after the projection's or
// reactor's position, as readAfter does.
func readFollower(ctx context.Context, q querier, name string, limit int) ([]store.Record, []string, bool, error) {
	records, txIDs, held, _, err := readAfter(ctx, q, followerFrom, limit, name)
	return records, txIDs, held, err
}

// setFollower records a projection's or reactor's position, forgetting its
// failure unless the event it failed on is still ahead, and announcing
// NoticeResumed when that failure had stopped it, so that the processes
// stopped on it go on, and NoticeAdvanced when advanced is set. It is one
// statement, so it needs no transaction of its own.
func setFollower(ctx context.Context, q querier, name, txID string, position uint64, advanced bool) error {
	_, err := q.ExecContext(ctx, `
		WITH passed AS (
			DELETE FROM urdr_failures f WHERE f.name = $1 AND NOT EXISTS (
				SELECT FROM urdr_events e WHERE e.position = f.position AND (e.tx_id, e.position) > ($2::xid8, $3))
			RETURNING stopped
		), recorded AS (
			INSERT INTO urdr_projections (name, tx_id, position) VALUES ($1, $2::xid8, $3)
			ON CONFLICT (name) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position
		)
		SELECT pg_notify($4, payload) FROM (
			SELECT $5::text AS payload WHERE EXISTS (SELECT FROM passed WHERE stopped)
			UNION ALL
			SELECT $6::text WHERE $7::boolean
		) AS notices`,
		name, txID, int64(position), channel, payloadResumed, payloadAdvanced, advanced)
	return err
}

// querier is a *sql.DB, a *sql.Conn or a *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// The places readAfter reads from, as a subquery giving the transaction id
// and position to read after: a projection's or reactor's (no row read
// yet starts from the first event), or an event's, which gives no row
// when no event, stored or deleted, has the position.
const (
	followerFrom = `SELECT coalesce(p.tx_id, '0'::xid8) AS tx_id, coalesce(p.position, 0) AS position
		FROM (SELECT) AS one LEFT JOIN urdr_projections p ON p.name = $2`
	positionFrom = `SELECT '0'::xid8 AS tx_id, 0::bigint AS position WHERE $2::bigint = 0
		UNION ALL (SELECT tx_id, position FROM urdr_events WHERE position = $2::bigint
			UNION ALL SELECT tx_id, position FROM urdr_gone WHERE position = $2::bigint LIMIT 1)`
)

// readAfter reads up to limit events after the place from names (with
// $2 bound to arg), in (tx_id, position) order, only from transactions
// older than every running one: an event's transaction may commit after
// one with a later position, and reading by position alone would pass it
// over. It returns the events, each one's transaction id, whether
// committed events are held back by a running transaction, and whether
// from gave a place to read after.
//
// It is one statement, so its read and its check for held events see one
// snapshot, and the horizon is that snapshot's: a transaction in another
// database ending between two statements would otherwise hide events from
// both, and its end is not announced here.
func readAfter(ctx context.Context, q querier, from string, limit int, arg any) ([]store.Record, []string, bool, bool, error) {
	// Every column of the batch is coalesced, so that a row with no event
	// (position 0) scans: it carries held when there is nothing to read.
	// The ORDER BY names b.tx_id, not the text output column tx_text.
	rows, err := q.QueryContext(ctx, `
		WITH f AS MATERIALIZED (
			-- Held back: an event at or above the horizon after the place,
			-- found as the first one after the later of the two, which an
			-- index scan finds at once. Computed once, not for each row.
			SELECT f.*, (SELECT true FROM urdr_events h
				WHERE (h.tx_id, h.position) > (greatest(f.horizon, f.tx_id), CASE WHEN f.horizon > f.tx_id THEN 0 ELSE f.position END)
				ORDER BY h.tx_id, h.position LIMIT 1) IS NOT NULL AS held
			FROM (SELECT f.tx_id, f.position, pg_snapshot_xmin(pg_current_snapshot()) AS horizon FROM (`+from+`) AS f) AS f
		)
		SELECT f.held,
			coalesce(b.tx_id::text, ''), coalesce(b.position, 0), coalesce(b.stream_type, ''), coalesce(b.stream_id, ''),
			coalesce(b.version, 0), coalesce(b.recorded_at, 'epoch'), coalesce(b.data, ''), coalesce(b.event, ''),
			coalesce(b.trace_context, ''), coalesce(b.command, ''), coalesce(b.run_id, ''), coalesce(b.caused_by, 0),
			coalesce(b.correlation_id, ''), coalesce(b.actor, '')
		FROM f LEFT JOIN LATERAL (
			SELECT e.* FROM urdr_events e
			WHERE (e.tx_id, e.position) > (f.tx_id, f.position) AND e.tx_id < f.horizon
			ORDER BY e.tx_id, e.position
			LIMIT $1
		) AS b ON true
		ORDER BY b.tx_id, b.position`, limit, arg)
	if err != nil {
		return nil, nil, false, false, err
	}
	defer func() { _ = rows.Close() }()
	var records []store.Record
	var txIDs []string
	var held, found bool
	var txID string
	sc := newRecordScanner(&held, &txID)
	for rows.Next() {
		if err := sc.scan(rows); err != nil {
			return nil, nil, false, false, err
		}
		found = true
		if sc.rec.Position == 0 {
			continue
		}
		records = append(records, sc.rec)
		txIDs = append(txIDs, txID)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, false, false, err
	}
	return records, txIDs, held, found, nil
}

// ReadAfter implements store.Store.
func (s *Store) ReadAfter(ctx context.Context, position uint64, limit int) ([]store.Record, bool, error) {
	if position > math.MaxInt64 {
		return nil, false, store.ErrUnknownPosition
	}
	records, _, held, found, err := readAfter(ctx, s.db, positionFrom, limit, int64(position))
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

// Skip implements store.Store.
func (s *Store) Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_skipped (name, position, error) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		name, int64(position), reason)
	return err
}

// Skipped implements store.Store.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT position, error, recorded_at FROM urdr_skipped WHERE name = $1 ORDER BY position`, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var skipped []store.Skipped
	for rows.Next() {
		var sk store.Skipped
		if err := rows.Scan(&sk.Position, &sk.Error, &sk.RecordedAt); err != nil {
			return nil, err
		}
		skipped = append(skipped, sk)
	}
	return skipped, rows.Err()
}

// Retry implements store.Store.
func (s *Store) Retry(ctx context.Context, name string, position uint64, apply func(context.Context, *sql.Tx, store.Record) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Deleted first: a concurrent retry waits here, then finds nothing.
		res, err := tx.ExecContext(ctx, `DELETE FROM urdr_skipped WHERE name = $1 AND position = $2`, name, int64(position))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotSkipped
		}
		var r store.Record
		err = scanRecord(tx.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM urdr_events WHERE position = $1`, int64(position)), &r)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // its stream was deleted: nothing is left to apply
		}
		if err != nil {
			return err
		}
		return apply(ctx, tx, r)
	})
}

// Reset implements store.Store.
func (s *Store) Reset(ctx context.Context, projection string, reset func(context.Context, *sql.Tx) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		if err := reset(ctx, tx); err != nil {
			return err
		}
		for _, q := range []string{`DELETE FROM urdr_projections WHERE name = $1`, `DELETE FROM urdr_skipped WHERE name = $1`,
			`DELETE FROM urdr_failures WHERE name = $1`} {
			if _, err := tx.ExecContext(ctx, q, projection); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2), pg_notify($1, $3)`, channel, payloadEvents, payloadResumed)
		return err
	})
}

// failureColumns are the columns scanFailure reads, in its order.
const failureColumns = `name, position, error, stopped, since, updated_at`

func scanFailure(row interface{ Scan(...any) error }, f *store.Failure) error {
	return row.Scan(&f.Name, &f.Position, &f.Error, &f.Stopped, &f.Since, &f.UpdatedAt)
}

// ReportFailure implements store.Store. It takes the follower's lock, so
// that it sees the position of a process that passed the event meanwhile.
func (s *Store) ReportFailure(ctx context.Context, f store.Failure) (store.Failure, error) {
	var out store.Failure
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, f.Name); err != nil {
			return err
		}
		// Only for an event still ahead, and for a stop, the next one read:
		// below the horizon, so that no transaction still running can
		// commit an event before it.
		err := scanFailure(tx.QueryRowContext(ctx, `
			INSERT INTO urdr_failures (name, position, error, stopped)
			SELECT $1, $2::bigint, $3, $4
			FROM (SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			             coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position) p
			WHERE $2::bigint = 0 OR EXISTS (
				SELECT FROM urdr_events e WHERE e.position = $2::bigint AND (e.tx_id, e.position) > (p.tx_id, p.position)
				AND (NOT $4 OR e.tx_id < pg_snapshot_xmin(pg_current_snapshot()) AND NOT EXISTS (
					SELECT FROM urdr_events o
					WHERE (o.tx_id, o.position) > (p.tx_id, p.position) AND (o.tx_id, o.position) < (e.tx_id, e.position))))
			ON CONFLICT (name) DO UPDATE SET
				since = CASE WHEN urdr_failures.position = excluded.position THEN urdr_failures.since ELSE now() END,
				position = excluded.position, error = excluded.error, stopped = excluded.stopped, updated_at = now()
			WHERE excluded.stopped OR NOT urdr_failures.stopped
			RETURNING `+failureColumns, f.Name, int64(f.Position), f.Error, f.Stopped), &out)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	return out, err
}

// Failures implements store.Store.
func (s *Store) Failures(ctx context.Context) ([]store.Failure, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+failureColumns+` FROM urdr_failures ORDER BY name`)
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		var at int64
		err := tx.QueryRowContext(ctx, `DELETE FROM urdr_failures WHERE name = $1 AND stopped RETURNING position`, projection).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestResume, projection, uint64(at), actor); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadResumed)
		return err
	})
}

// recordDone records a request that succeeded as it was made.
func recordDone(ctx context.Context, tx *sql.Tx, kind store.RequestKind, name string, position uint64, actor string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, finished_at) VALUES ($1, $2, $3, $4, now())`,
		string(kind), name, int64(position), actor)
	return err
}

// SkipFailed implements store.Store.
func (s *Store) SkipFailed(ctx context.Context, projection string, position uint64, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		var at uint64
		var reason string
		err := tx.QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = $1`, projection).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		// The event must be the next one, below the horizon as readFollower
		// reads, so that no transaction still running can commit an event
		// before it.
		var txID string
		err = tx.QueryRowContext(ctx, `
			SELECT e.tx_id::text FROM urdr_events e,
			     (SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			             coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position) p
			WHERE e.position = $2 AND (e.tx_id, e.position) > (p.tx_id, p.position)
			AND e.tx_id < pg_snapshot_xmin(pg_current_snapshot()) AND NOT EXISTS (
				SELECT FROM urdr_events o
				WHERE (o.tx_id, o.position) > (p.tx_id, p.position) AND (o.tx_id, o.position) < (e.tx_id, e.position))`,
			projection, int64(at)).Scan(&txID)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, projection, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestSkipFailed, projection, at, actor); err != nil {
			return err
		}
		if err := setFollower(ctx, tx, projection, txID, at, false); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `SELECT pg_notify($1, $2), pg_notify($1, $3)`, channel, payloadAdvanced, payloadResumed)
		return err
	})
}

// SkipReaction implements store.Store.
func (s *Store) SkipReaction(ctx context.Context, reactor, partition string, position uint64, actor string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// Waits for a reaction in progress (React holds the lock while it
		// reacts), which may pass the event.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, partition); err != nil {
			return err
		}
		var at uint64
		var reason string
		err := tx.QueryRowContext(ctx, `SELECT position, error FROM urdr_failures WHERE name = $1`, partition).Scan(&at, &reason)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if position != 0 && position != at {
			return store.ErrNotFailing
		}
		// The partition read the event to fail on it, so every event before
		// it is committed; those it has not recorded are other partitions'.
		var txID string
		err = tx.QueryRowContext(ctx, `
			SELECT e.tx_id::text FROM urdr_events e
			WHERE e.position = $2 AND (e.tx_id, e.position) > (
				coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8),
				coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0))`,
			partition, int64(at)).Scan(&txID)
		if errors.Is(err, sql.ErrNoRows) {
			return store.ErrNotFailing
		}
		if err != nil {
			return err
		}
		if err := s.Skip(ctx, tx, reactor, at, reason); err != nil {
			return err
		}
		if err := recordDone(ctx, tx, store.RequestSkipFailed, partition, at, actor); err != nil {
			return err
		}
		if err := setFollower(ctx, tx, partition, txID, at, false); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadResumed)
		return err
	})
}

// ProjectionVersion implements store.Store.
func (s *Store) ProjectionVersion(ctx context.Context, tx *sql.Tx, projection string) (store.ProjectionVersion, bool, error) {
	var v store.ProjectionVersion
	err := tx.QueryRowContext(ctx, `SELECT version, digest FROM urdr_projection_versions WHERE name = $1`, projection).Scan(&v.Version, &v.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return store.ProjectionVersion{}, false, nil
	}
	return v, err == nil, err
}

// SetProjectionVersion implements store.Store.
func (s *Store) SetProjectionVersion(ctx context.Context, tx *sql.Tx, projection string, v store.ProjectionVersion) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_projection_versions (name, version, digest) VALUES ($1, $2, $3)
		ON CONFLICT (name) DO UPDATE SET version = excluded.version, digest = excluded.digest`,
		projection, v.Version, v.Digest)
	return err
}

// replayBatch is how many events Replay reads at a time.
const replayBatch = 1000

// Replay implements store.Store.
func (s *Store) Replay(ctx context.Context, projection string, types []string, reset func(context.Context, *sql.Tx) error, apply func(context.Context, *sql.Tx, []store.Record) error) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		// So that two processes replaying the projection take turns, and
		// the second sees what the first did.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+followerLock+`)`, projection); err != nil {
			return err
		}
		// Conflicts with appending, not with reading: commands wait until
		// the replay ends, and every event appended before it is committed
		// once the lock is taken.
		if _, err := tx.ExecContext(ctx, `LOCK TABLE urdr_events IN SHARE MODE`); err != nil {
			return err
		}
		if err := reset(ctx, tx); err != nil {
			return err
		}
		txID, position := "0", int64(0)
		for {
			rows, err := tx.QueryContext(ctx, `
				SELECT tx_id::text, `+recordColumns+` FROM urdr_events
				WHERE stream_type = ANY($1) AND (tx_id, position) > ($2::xid8, $3)
				ORDER BY urdr_events.tx_id, position LIMIT $4`, types, txID, position, replayBatch)
			if err != nil {
				return err
			}
			var records []store.Record
			sc := newRecordScanner(&txID)
			for rows.Next() {
				if err := sc.scan(rows); err != nil {
					_ = rows.Close()
					return err
				}
				records = append(records, sc.rec)
				position = int64(sc.rec.Position)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if len(records) == 0 {
				return nil
			}
			if err := apply(ctx, tx, records); err != nil {
				return err
			}
		}
	})
}

// Schedule implements store.Store.
func (s *Store) Schedule(ctx context.Context, sc store.Scheduled) error {
	return s.inTx(ctx, func(tx *sql.Tx) error { return schedule(ctx, tx, sc, "") })
}

// ChangeTimer implements store.Store.
func (s *Store) ChangeTimer(ctx context.Context, tx *sql.Tx, c store.TimerChange) error {
	// The row lock the upsert takes makes concurrent changes to the timer
	// take turns. Changes are ordered as reactors read events, by their
	// transaction ids first: an event's position does not say which of two
	// transactions committed first. (A position no event has, which only a
	// test makes, orders by itself.)
	res, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_timers (timer, tx_id, position)
		VALUES ($1, coalesce(
			(SELECT tx_id FROM urdr_events WHERE position = $2),
			(SELECT tx_id FROM urdr_gone WHERE position = $2), '0'), $2)
		ON CONFLICT (timer) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position
		WHERE (urdr_timers.tx_id, urdr_timers.position) < (excluded.tx_id, excluded.position)`,
		c.Timer, int64(c.Position))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE timer = $1`, c.Timer); err != nil {
		return err
	}
	if c.Schedule == nil {
		return nil
	}
	return schedule(ctx, tx, *c.Schedule, c.Timer)
}

// schedule records a command under the timer, or under none when timer is
// empty, and announces it.
func schedule(ctx context.Context, tx *sql.Tx, sc store.Scheduled, timer string) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO urdr_schedule (key, command, data, due_at, trace_context, caused_by, correlation_id, actor, timer)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, ''))
		ON CONFLICT (key) DO NOTHING`, sc.Key, sc.Command, sc.Data, sc.Due, sc.TraceContext,
		int64(sc.Origin.CausedBy), sc.Origin.CorrelationID, sc.Origin.Actor, timer); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadSchedule)
	return err
}

// claim is how long Due keeps the commands it returns from other processes.
const claim = time.Minute

// Due implements store.Store.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	var due []store.Scheduled
	next := time.Duration(-1)
	// One transaction, so both queries compare with the same now(): a
	// command falling due between them would otherwise be in neither.
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		// Claimed for a while, so that another process does not run them
		// too; one left claimed by a process that stopped runs once the
		// claim runs out.
		rows, err := tx.QueryContext(ctx, `
			WITH due AS (
				SELECT key FROM urdr_schedule WHERE coalesce(retry_at, due_at) <= now()
				ORDER BY coalesce(retry_at, due_at) LIMIT $1 FOR UPDATE SKIP LOCKED
			)
			UPDATE urdr_schedule s SET retry_at = now() + $2 * interval '1 microsecond'
			FROM due WHERE s.key = due.key
			RETURNING s.key, coalesce(s.timer, ''), s.command, s.data, s.due_at, s.trace_context, s.caused_by, s.correlation_id, s.actor, s.retry_at`,
			limit, claim.Microseconds())
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var sc store.Scheduled
			if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &sc.Due, &sc.TraceContext,
				&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &sc.Claim); err != nil {
				return err
			}
			due = append(due, sc)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		slices.SortFunc(due, func(a, b store.Scheduled) int { return a.Due.Compare(b.Due) })
		// Measured by the database's clock, which due times are compared
		// with.
		var seconds sql.NullFloat64
		if err := tx.QueryRowContext(ctx, `
			SELECT extract(epoch FROM min(coalesce(retry_at, due_at)) - now()) FROM urdr_schedule
			WHERE coalesce(retry_at, due_at) > now()`).Scan(&seconds); err != nil {
			return err
		}
		if seconds.Valid {
			next = time.Duration(seconds.Float64 * float64(time.Second))
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return due, next, nil
}

// PutOff implements store.Store. The delay doubles from a second up to an
// hour.
func (s *Store) PutOff(ctx context.Context, sc store.Scheduled) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE urdr_schedule SET attempts = attempts + 1,
		retry_at = now() + least(interval '1 second' * power(2, least(attempts, 12)), interval '1 hour')
		WHERE key = $1 AND retry_at = $2`, sc.Key, sc.Claim)
	return err
}

// Done implements store.Store.
func (s *Store) Done(ctx context.Context, sc store.Scheduled) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1 AND retry_at = $2`, sc.Key, sc.Claim)
	return err
}

// MaxConns is the most connections the store's pool opens.
func (s *Store) MaxConns() int {
	return int(s.pool.Config().MaxConns)
}

// Unschedule implements store.Store.
func (s *Store) Unschedule(ctx context.Context, key string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
	return err
}

// Schedules implements store.Store.
func (s *Store) Schedules(ctx context.Context, f store.ScheduleFilter) ([]store.Scheduled, error) {
	limit := sql.NullInt64{Int64: int64(f.Limit), Valid: f.Limit > 0}
	rows, err := s.db.QueryContext(ctx, `
		SELECT key, coalesce(timer, ''), command, data, due_at, trace_context, caused_by, correlation_id, actor, coalesce(retry_at, due_at), attempts
		FROM urdr_schedule
		WHERE ($1 = '' OR command = $1) AND ($3 = '' OR (coalesce(retry_at, due_at), key) > ($2::timestamptz, $3))
		AND ($5 = '' OR starts_with(timer, $5))
		ORDER BY coalesce(retry_at, due_at), key LIMIT $4`, f.Command, f.After.Next, f.After.Key, limit, reactorTimers(f.Reactor))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []store.Scheduled
	for rows.Next() {
		var sc store.Scheduled
		if err := rows.Scan(&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &sc.Due, &sc.TraceContext,
			&sc.Origin.CausedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor, &sc.Next, &sc.Attempts); err != nil {
			return nil, err
		}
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
	return s.inTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotScheduled
		}
		return recordDone(ctx, tx, store.RequestUnschedule, key, 0, actor)
	})
}

// Reached implements store.Store.
func (s *Store) Reached(ctx context.Context, projection string, position uint64) (bool, error) {
	var reached sql.NullBool
	err := s.db.QueryRowContext(ctx, `
		SELECT (p.tx_id, p.position) >= (e.tx_id, e.position)
		FROM (SELECT tx_id, position FROM urdr_events WHERE position = $2
		      UNION ALL SELECT tx_id, position FROM urdr_gone WHERE position = $2) e
		LEFT JOIN urdr_projections p ON p.name = $1`, projection, int64(position)).Scan(&reached)
	if errors.Is(err, sql.ErrNoRows) {
		return false, store.ErrUnknownPosition
	}
	return reached.Bool, err
}

// Seed implements store.Store.
func (s *Store) Seed(ctx context.Context, reactor string, current []string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('urdr:reactor:' || $1, 0))`, reactor); err != nil {
			return err
		}
		var before []string
		var data []byte
		err := tx.QueryRowContext(ctx, `SELECT to_json(partitions) FROM urdr_reactors WHERE name = $1`, reactor).Scan(&data)
		if err == nil {
			err = json.Unmarshal(data, &before)
		}
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Recorded before reactors' names were: every earlier name.
			rows, err := tx.QueryContext(ctx, `
				SELECT name FROM urdr_projections
				WHERE (name = $1 OR left(name, length($1) + 1) = $1 || '#') AND name <> ALL ($2::text[])`, reactor, current)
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
		if _, err := tx.ExecContext(ctx, `DELETE FROM urdr_failures WHERE name = ANY ($1::text[])`, before); err != nil {
			return err
		}
		// A current name goes on from the earliest of the names before,
		// unless it is already further on (a stale position, from when the
		// reactor last had these names, is moved up).
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO urdr_projections (name, tx_id, position)
			SELECT c.name, e.tx_id, e.position FROM unnest($2::text[]) AS c(name)
			CROSS JOIN (SELECT tx_id, position FROM urdr_projections WHERE name = ANY ($1::text[])
			            ORDER BY tx_id, position LIMIT 1) e
			ON CONFLICT (name) DO UPDATE SET tx_id = excluded.tx_id, position = excluded.position
			WHERE (urdr_projections.tx_id, urdr_projections.position) < (excluded.tx_id, excluded.position)`,
			before, current); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO urdr_reactors (name, partitions) VALUES ($1, $2)
			ON CONFLICT (name) DO UPDATE SET partitions = excluded.partitions`, reactor, current)
		return err
	})
}

// Register implements store.Store.
func (s *Store) Register(ctx context.Context, entries []store.RegistryEntry) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, e := range entries {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO urdr_registry (kind, name, digest, data, version) VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (kind, name, digest) DO UPDATE SET version = excluded.version, last_seen_at = now()`,
				string(e.Kind), e.Name, e.Digest, e.Data, e.Version); err != nil {
				return err
			}
		}
		return nil
	})
}

// Registry implements store.Store.
func (s *Store) Registry(ctx context.Context) ([]store.RegistryEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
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
		if err := rows.Scan(&e.Kind, &e.Name, &e.Digest, &e.Version, &e.FirstSeenAt, &e.LastSeenAt); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// RegistryData implements store.Store.
func (s *Store) RegistryData(ctx context.Context, entries []store.RegistryEntry) error {
	for i, e := range entries {
		if err := s.db.QueryRowContext(ctx, `SELECT data FROM urdr_registry WHERE kind = $1 AND name = $2 AND digest = $3`,
			string(e.Kind), e.Name, e.Digest).Scan(&entries[i].Data); err != nil {
			return err
		}
	}
	return nil
}

// requestColumns are the columns scanRequest reads, in its order: whether
// a request is running or expired is judged by the database's clock.
var requestColumns = `id, kind, name, position, actor, requested_at, finished_at, canceled, error,
	coalesce(claimed_until > now(), false),
	` + requestExpired

// requestPending and requestExpired are whether an unfinished request is
// pending or expired, by the database's clock.
var (
	expirySQL      = strconv.FormatInt(store.RequestExpiry.Microseconds(), 10) + ` * interval '1 microsecond'`
	claimsSQL      = strconv.Itoa(store.RequestClaims)
	requestPending = `(claimed_until IS NULL AND requested_at > now() - ` + expirySQL + ` OR claimed_until <= now() AND claims < ` + claimsSQL + `)`
	requestExpired = `(claimed_until IS NULL AND requested_at <= now() - ` + expirySQL + ` OR claimed_until <= now() AND claims >= ` + claimsSQL + `)`
)

func scanRequest(row interface{ Scan(...any) error }) (store.Request, error) {
	var r store.Request
	var finished sql.NullTime
	var failure sql.NullString
	var canceled, running, expired bool
	if err := row.Scan(&r.ID, &r.Kind, &r.Name, &r.Position, &r.Actor, &r.RequestedAt, &finished, &canceled, &failure, &running, &expired); err != nil {
		return r, err
	}
	r.FinishedAt, r.Error = finished.Time, failure.String
	r.State = requestState(finished.Valid, canceled, failure.Valid, running, expired)
	return r, nil
}

// requestState is the state of a request that finished (and was canceled,
// or failed) or not, and is running or expired.
func requestState(finished, canceled, failed, running, expired bool) store.RequestState {
	switch {
	case finished && canceled:
		return store.RequestCanceled
	case finished && failed:
		return store.RequestFailed
	case finished:
		return store.RequestSucceeded
	case running:
		return store.RequestRunning
	case expired:
		return store.RequestExpired
	default:
		return store.RequestPending
	}
}

// Request implements store.Store.
func (s *Store) Request(ctx context.Context, r store.Request) (uint64, error) {
	var id uint64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor) VALUES ($1, $2, $3, $4) RETURNING id`,
			string(r.Kind), r.Name, int64(r.Position), r.Actor).Scan(&id); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `SELECT pg_notify($1, $2)`, channel, payloadRequested)
		return err
	})
	return id, err
}

// ClaimRequests implements store.Store.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	rows, err := s.db.QueryContext(ctx, `
		WITH pending AS (
			SELECT id AS pending_id FROM urdr_requests
			WHERE finished_at IS NULL AND name = ANY ($1::text[]) AND `+requestPending+`
			ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED
		)
		UPDATE urdr_requests r SET claimed_until = now() + $3 * interval '1 microsecond', claims = claims + 1
		FROM pending WHERE r.id = pending.pending_id
		RETURNING `+requestColumns, names, limit, store.RequestClaim.Microseconds())
	if err != nil {
		return nil, err
	}
	return requests(rows)
}

// ExtendRequest implements store.Store.
func (s *Store) ExtendRequest(ctx context.Context, id uint64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE urdr_requests SET claimed_until = now() + $2 * interval '1 microsecond' WHERE id = $1 AND finished_at IS NULL`,
		int64(id), store.RequestClaim.Microseconds())
	return err
}

// FinishRequest implements store.Store.
func (s *Store) FinishRequest(ctx context.Context, id uint64, failure string) error {
	// Over a cancel made while its claim had run out, since it ran anyway.
	_, err := s.db.ExecContext(ctx, `
		UPDATE urdr_requests SET finished_at = now(), canceled = false, error = nullif($2, '')
		WHERE id = $1 AND (finished_at IS NULL OR canceled AND claimed_until IS NOT NULL)`,
		int64(id), failure)
	return err
}

// CancelRequest implements store.Store.
func (s *Store) CancelRequest(ctx context.Context, id uint64) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE urdr_requests SET finished_at = now(), canceled = true
		WHERE id = $1 AND finished_at IS NULL AND `+requestPending, int64(id))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return store.ErrNotPending
	}
	return nil
}

// Requests implements store.Store.
func (s *Store) Requests(ctx context.Context, f store.RequestFilter) ([]store.Request, error) {
	limit := sql.NullInt64{Int64: int64(f.Limit), Valid: f.Limit > 0}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+requestColumns+` FROM urdr_requests
		WHERE ($1::bigint = 0 OR id = $1::bigint) AND ($2 = '' OR name = $2) AND ($3::bigint = 0 OR id < $3::bigint)
			AND (NOT $5 OR finished_at IS NULL AND NOT `+requestExpired+`)
		ORDER BY id DESC LIMIT $4`, int64(f.ID), f.Name, int64(f.Before), limit, f.Open)
	if err != nil {
		return nil, err
	}
	return requests(rows)
}

// PurgeRequests implements store.Store.
func (s *Store) PurgeRequests(ctx context.Context, age time.Duration) error {
	_, err := s.db.ExecContext(ctx, `
		DELETE FROM urdr_requests
		WHERE requested_at < now() - $1 * interval '1 microsecond'
			AND (finished_at IS NOT NULL OR `+requestExpired+`)`, age.Microseconds())
	return err
}

// requests reads the rows as requests and closes them.
func requests(rows *sql.Rows) ([]store.Request, error) {
	defer func() { _ = rows.Close() }()
	var out []store.Request
	for rows.Next() {
		r, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Progress implements store.Store.
func (s *Store) Progress(ctx context.Context, name string) (store.Progress, error) {
	var p store.Progress
	var oldest sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		WITH p AS (
			SELECT coalesce((SELECT tx_id FROM urdr_projections WHERE name = $1), '0'::xid8) AS tx_id,
			       coalesce((SELECT position FROM urdr_projections WHERE name = $1), 0) AS position
		)
		SELECT p.position, count(e.position), min(e.recorded_at)
		FROM p LEFT JOIN urdr_events e ON (e.tx_id, e.position) > (p.tx_id, p.position)
		GROUP BY p.position`, name).Scan(&p.Position, &p.Behind, &oldest)
	p.Oldest = oldest.Time
	return p, err
}

// Overdue implements store.Store.
func (s *Store) Overdue(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM urdr_schedule WHERE due_at <= now()`).Scan(&n)
	return n, err
}

// Activity implements store.Store.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var a store.Activity
	var head, from int64
	if err := s.db.QueryRowContext(ctx, `SELECT coalesce(max(position), 0) FROM urdr_events`).Scan(&head); err != nil {
		return a, err
	}
	a.Head, from = uint64(head), head-int64(limit)
	if err := s.db.QueryRowContext(ctx, `
		SELECT coalesce((SELECT recorded_at >= $2 FROM urdr_events WHERE position <= $1 ORDER BY position DESC LIMIT 1), false)`,
		from, since).Scan(&a.Partial); err != nil {
		return a, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT (extract(epoch FROM recorded_at - $2) * 1000000)::bigint / $3, stream_type, event, count(*)
		FROM urdr_events WHERE position > $1 AND position <= $4 AND recorded_at >= $2
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, from, since, bucket.Microseconds(), head)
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

// Listen implements store.Store.
func (s *Store) Listen(ctx context.Context, notify func(store.Notice)) error {
	pooled, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// A listening connection must not go back to the pool.
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return err
	}
	notify(store.NoticeListening)
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		switch n.Payload {
		case payloadSchedule:
			notify(store.NoticeScheduled)
		case payloadAdvanced:
			notify(store.NoticeAdvanced)
		case payloadResumed:
			notify(store.NoticeResumed)
		case payloadRequested:
			notify(store.NoticeRequested)
		default:
			notify(store.NoticeEvents)
		}
	}
}

// Purge implements store.Store.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM urdr_commands WHERE recorded_at < now() - $1 * interval '1 microsecond'`,
		retention.Microseconds())
	return err
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
