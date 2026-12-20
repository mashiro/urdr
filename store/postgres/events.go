package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

const historyColumns = `shard,seq,stream_type,stream_id,version,event_case,data,recorded_at,stored_at,
 command,run_id,caused_by,correlation_id,actor,trace_parent`

// streamHistory is only for stream reads. Imported events keep their source
// key and must never enter the destination's reactor or subscription log.
const streamHistory = `(SELECT ` + historyColumns + `, ''::text AS origin FROM urdr_events
 UNION ALL SELECT ` + historyColumns + `, origin FROM urdr_imports) AS history`

// notDeletedSQL filters out streams deleted after a round-trip move without
// deleting the former owner's immutable urdr_events log. Using query parameters
// keeps it an uncorrelated InitPlan (one PK lookup per query, never per row).
const notDeletedSQL = `NOT EXISTS (SELECT 1 FROM urdr_deleted WHERE shard = $1 AND stream_type = $2 AND stream_id = $3)`

// activePartitionSQL checks active ownership in the same MVCC snapshot as a
// lock-free read query (no FOR SHARE / MultiXact contention on hot buckets).
const activePartitionSQL = `EXISTS (SELECT 1 FROM urdr_partitions WHERE stream_type = $2 AND stream_id = urdr_partition_id($3) AND state = 'active')`

// Load streams a stream's events in version order (or newest first).
func (s *Store) Load(ctx context.Context, stream store.StreamRef, r store.Range) iter.Seq2[store.Record, error] {
	return func(yield func(store.Record, error) bool) {
		if r.After > math.MaxInt64 {
			return
		}
		shard := store.Shard(stream, s.shards)
		before := int64(0)
		if r.Before > 0 && r.Before <= math.MaxInt64 {
			before = int64(r.Before)
		}
		order := "ASC"
		if r.Newest {
			order = "DESC"
		}
		limitSQL := ""
		args := []any{shard, stream.Type, stream.ID, int64(r.After), before}
		if r.Limit > 0 {
			limitSQL = " LIMIT $6"
			args = append(args, r.Limit)
		}
		fenced := s.cellReads.Load()
		var q string
		if r.DataOnly {
			body := `SELECT origin, version, seq, data, event_case FROM ` + streamHistory + `
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND ` + notDeletedSQL + `
				  AND version > $4 AND ($5::INT8 = 0 OR version < $5)
				ORDER BY version ` + order + limitSQL
			if fenced {
				// active is a 1-row CTE, so PostgreSQL evaluates the inner ORDER BY
				// in the Merge Append and streams h in version order when active.ok is true.
				q = `WITH active AS (SELECT ` + activePartitionSQL + ` AS ok)
					SELECT 0::INT2 AS kind, ''::text AS origin, 0::INT8 AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::text AS event_case
					FROM active WHERE NOT active.ok
					UNION ALL
					SELECT 1::INT2 AS kind, h.* FROM (` + body + `) h, active WHERE active.ok`
			} else {
				q = body
			}
		} else {
			body := `SELECT origin, version, seq, data, event_case, recorded_at,
				        command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
				FROM ` + streamHistory + `
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND ` + notDeletedSQL + `
				  AND version > $4 AND ($5::INT8 = 0 OR version < $5)
				ORDER BY version ` + order + limitSQL
			if fenced {
				q = `WITH active AS (SELECT ` + activePartitionSQL + ` AS ok)
					SELECT 0::INT2 AS kind, ''::text AS origin, 0::INT8 AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::text AS event_case,
					       NULL::timestamptz AS recorded_at, ''::text AS command, ''::text AS run_id, ''::text AS caused_by,
					       ''::text AS correlation_id, ''::text AS actor, ''::text AS trace_parent, NULL::timestamptz AS stored_at
					FROM active WHERE NOT active.ok
					UNION ALL
					SELECT 1::INT2 AS kind, h.* FROM (` + body + `) h, active WHERE active.ok`
			} else {
				q = body
			}
		}
		rows, err := s.pool.Query(ctx, q, args...)
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		defer rows.Close()
		for rows.Next() {
			rec := store.Record{Stream: stream, Shard: shard}
			var kind int16
			var ver, seq int64
			if r.DataOnly {
				if fenced {
					if err := rows.Scan(&kind, &rec.Source, &ver, &seq, &rec.Data, &rec.Case); err != nil {
						yield(store.Record{}, err)
						return
					}
					if kind == 0 {
						yield(store.Record{}, ErrMoving)
						return
					}
				} else if err := rows.Scan(&rec.Source, &ver, &seq, &rec.Data, &rec.Case); err != nil {
					yield(store.Record{}, err)
					return
				}
			} else {
				var causedBy string
				if fenced {
					var recordedAt, storedAt *time.Time
					if err := rows.Scan(
						&kind, &rec.Source, &ver, &seq, &rec.Data, &rec.Case, &recordedAt,
						&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy,
						&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext, &storedAt,
					); err != nil {
						yield(store.Record{}, err)
						return
					}
					if kind == 0 {
						yield(store.Record{}, ErrMoving)
						return
					}
					if recordedAt != nil {
						rec.RecordedAt = *recordedAt
					}
					if storedAt != nil {
						rec.StoredAt = *storedAt
					}
				} else if err := rows.Scan(
					&rec.Source, &ver, &seq, &rec.Data, &rec.Case, &rec.RecordedAt,
					&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy,
					&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext, &rec.StoredAt,
				); err != nil {
					yield(store.Record{}, err)
					return
				}
				cb, err := store.ParseEventKey(causedBy)
				if err != nil {
					yield(store.Record{}, err)
					return
				}
				rec.Metadata.CausedBy = cb
			}
			rec.Version = uint64(ver)
			rec.Seq = uint64(seq)
			if !yield(rec, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(store.Record{}, err)
		}
	}
}

// LoadFromSnapshot loads a stream's snapshot and subsequent events in one query.
func (s *Store) LoadFromSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, []store.Record, error) {
	shard := store.Shard(stream, s.shards)
	upToArg := int64(0)
	if upTo > 0 && upTo <= math.MaxInt64 {
		upToArg = int64(upTo)
	}
	fenced := s.cellReads.Load()
	q := `
		WITH snap AS (
			SELECT version, data FROM urdr_snapshots
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3 AND state_version = $4
			  AND ` + notDeletedSQL + `
			  AND ($5::INT8 = 0 OR version <= $5)
		)
		SELECT 0::INT2 AS kind, ''::text AS origin, version, 0::INT8 AS seq, data, ''::TEXT AS event_case
		FROM snap
		UNION ALL
		SELECT 1::INT2 AS kind, origin, version, seq, data, event_case
		FROM ` + streamHistory + `
		WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
		  AND ` + notDeletedSQL + `
		  AND version > COALESCE((SELECT version FROM snap), 0)
		  AND ($5::INT8 = 0 OR version <= $5)
		ORDER BY kind, version`
	if fenced {
		q = `
		WITH active AS (SELECT ` + activePartitionSQL + ` AS ok),
		snap AS (
			SELECT version, data FROM urdr_snapshots, active
			WHERE active.ok AND shard = $1 AND stream_type = $2 AND stream_id = $3 AND state_version = $4
			  AND ` + notDeletedSQL + `
			  AND ($5::INT8 = 0 OR version <= $5)
		)
		SELECT -1::INT2 AS kind, ''::text AS origin, 0::INT8 AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::TEXT AS event_case
		FROM active WHERE NOT active.ok
		UNION ALL
		SELECT 0::INT2 AS kind, ''::text AS origin, version, 0::INT8 AS seq, data, ''::TEXT AS event_case
		FROM snap
		UNION ALL
		SELECT 1::INT2 AS kind, origin, version, seq, data, event_case
		FROM ` + streamHistory + `, active
		WHERE active.ok AND shard = $1 AND stream_type = $2 AND stream_id = $3
		  AND ` + notDeletedSQL + `
		  AND version > COALESCE((SELECT version FROM snap), 0)
		  AND ($5::INT8 = 0 OR version <= $5)
		ORDER BY kind, version`
	}
	rows, err := s.pool.Query(ctx, q, shard, stream.Type, stream.ID, stateVersion, upToArg)
	if err != nil {
		return store.Snapshot{}, false, nil, err
	}
	defer rows.Close()
	var snap store.Snapshot
	var hasSnap bool
	var records []store.Record
	for rows.Next() {
		var kind int16
		var source string
		var ver, seq int64
		var data []byte
		var evCase string
		if err := rows.Scan(&kind, &source, &ver, &seq, &data, &evCase); err != nil {
			return store.Snapshot{}, false, nil, err
		}
		if kind < 0 {
			return store.Snapshot{}, false, nil, ErrMoving
		}
		if kind == 0 {
			snap = store.Snapshot{Version: uint64(ver), Data: data}
			hasSnap = true
			continue
		}
		records = append(records, store.Record{
			Stream: stream, Source: source,
			Shard:   shard,
			Version: uint64(ver),
			Seq:     uint64(seq),
			Data:    data,
			Case:    evCase,
		})
	}
	if err := rows.Err(); err != nil {
		return store.Snapshot{}, false, nil, err
	}
	return snap, hasSnap, records, nil
}

// Event returns the stored event at key.
func (s *Store) Event(ctx context.Context, key store.EventKey) (store.Record, error) {
	if key.IsZero() {
		return store.Record{}, store.ErrUnknownPosition
	}
	return scanRecord(s.pool.QueryRow(ctx, eventByKeySQL, key.Shard, int64(key.Seq)))
}

const eventByKeySQL = `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
		FROM urdr_events
		WHERE shard = $1 AND seq = $2`

// scanRecord decodes the event columns shared by point reads and log batches.
func scanRecord(row pgx.Row) (store.Record, error) {
	var rec store.Record
	var ver, seq int64
	var causedBy string
	err := row.Scan(
		&rec.Shard, &seq, &rec.Stream.Type, &rec.Stream.ID, &ver,
		&rec.Case, &rec.Data, &rec.RecordedAt,
		&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy,
		&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext, &rec.StoredAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Record{}, store.ErrUnknownPosition
	}
	if err != nil {
		return store.Record{}, err
	}
	cb, err := store.ParseEventKey(causedBy)
	if err != nil {
		return store.Record{}, err
	}
	rec.Version = uint64(ver)
	rec.Seq = uint64(seq)
	rec.Metadata.CausedBy = cb
	return rec, nil
}

// Streams lists streams of f.Type in UTF-8 byte order (1 row per stream).
func (s *Store) Streams(ctx context.Context, f store.StreamFilter) ([]store.StreamInfo, error) {
	from, inclusive, to := f.Bounds()
	q := `SELECT stream_id, version, updated_at FROM urdr_streams WHERE stream_type = $1`
	args := []any{f.Type}
	argN := 2
	if from != "" {
		op := ">"
		if inclusive {
			op = ">="
		}
		q += fmt.Sprintf(" AND stream_id %s $%d", op, argN)
		args = append(args, from)
		argN++
	}
	if to != "" {
		q += fmt.Sprintf(" AND stream_id < $%d", argN)
		args = append(args, to)
		argN++
	}
	q += " ORDER BY stream_id ASC"
	if f.Limit > 0 {
		q += fmt.Sprintf(" LIMIT $%d", argN)
		args = append(args, f.Limit)
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.StreamInfo
	for rows.Next() {
		var id string
		var ver int64
		var updated time.Time
		if err := rows.Scan(&id, &ver, &updated); err != nil {
			return nil, err
		}
		out = append(out, store.StreamInfo{
			Stream:    store.StreamRef{Type: f.Type, ID: id},
			Version:   uint64(ver),
			UpdatedAt: updated,
		})
	}
	return out, rows.Err()
}

// LoadSnapshot returns a stream's snapshot for stateVersion at or before upTo.
func (s *Store) LoadSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, error) {
	shard := store.Shard(stream, s.shards)
	upToArg := int64(0)
	if upTo > 0 && upTo <= math.MaxInt64 {
		upToArg = int64(upTo)
	}
	if !s.cellReads.Load() {
		var ver int64
		var data []byte
		err := s.pool.QueryRow(ctx, `
			SELECT version, data FROM urdr_snapshots
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3 AND state_version = $4
			  AND `+notDeletedSQL+`
			  AND ($5::INT8 = 0 OR version <= $5)`,
			shard, stream.Type, stream.ID, stateVersion, upToArg,
		).Scan(&ver, &data)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.Snapshot{}, false, nil
		}
		if err != nil {
			return store.Snapshot{}, false, err
		}
		return store.Snapshot{Version: uint64(ver), Data: data}, true, nil
	}
	var active bool
	var ver *int64
	var data []byte
	err := s.pool.QueryRow(ctx, `
		SELECT `+activePartitionSQL+`, s.version, s.data
		FROM (SELECT 1) AS _
		LEFT JOIN urdr_snapshots s
		  ON s.shard = $1 AND s.stream_type = $2 AND s.stream_id = $3 AND s.state_version = $4
		 AND `+notDeletedSQL+`
		 AND ($5::INT8 = 0 OR s.version <= $5)`,
		shard, stream.Type, stream.ID, stateVersion, upToArg,
	).Scan(&active, &ver, &data)
	if err != nil {
		return store.Snapshot{}, false, err
	}
	if !active {
		return store.Snapshot{}, false, ErrMoving
	}
	if ver == nil {
		return store.Snapshot{}, false, nil
	}
	return store.Snapshot{Version: uint64(*ver), Data: data}, true, nil
}

// ReadHistoryPage atomically reads a stream's head version (when through is 0)
// and up to limit events in (after, through] in a single lock-free MVCC snapshot.
func (s *Store) ReadHistoryPage(ctx context.Context, stream store.StreamRef, after, through uint64, limit int) (uint64, []store.Record, error) {
	if after > math.MaxInt64 || through > math.MaxInt64 {
		return 0, nil, errors.New("postgres: version out of range")
	}
	shard := store.Shard(stream, s.shards)
	fenced := s.cellReads.Load()
	q := `
		WITH head AS (
			SELECT CASE WHEN $5::INT8 > 0 THEN $5::INT8 ELSE COALESCE((
				SELECT version FROM ` + streamHistory + `
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND ` + notDeletedSQL + `
				ORDER BY version DESC LIMIT 1
			), 0) END AS v
		)
		SELECT 0::INT2 AS kind, ''::text AS origin, head.v AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::text AS event_case
		FROM head
		UNION ALL
		SELECT 1::INT2 AS kind, h.origin, h.version, h.seq, h.data, h.event_case
		FROM (
			SELECT origin, version, seq, data, event_case
			FROM ` + streamHistory + `
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
			  AND ` + notDeletedSQL + `
			  AND version > $4 AND version <= (SELECT v FROM head)
			ORDER BY version ASC
			LIMIT $6
		) h
		ORDER BY kind, version`
	if fenced {
		q = `
		WITH active AS (SELECT ` + activePartitionSQL + ` AS ok),
		head AS (
			SELECT CASE WHEN NOT active.ok THEN -1::INT8
			            WHEN $5::INT8 > 0 THEN $5::INT8
			            ELSE COALESCE((
				SELECT version FROM ` + streamHistory + `
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND ` + notDeletedSQL + `
				ORDER BY version DESC LIMIT 1
			), 0) END AS v, active.ok
			FROM active
		)
		SELECT 0::INT2 AS kind, ''::text AS origin, head.v AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::text AS event_case
		FROM head
		UNION ALL
		SELECT 1::INT2 AS kind, h.origin, h.version, h.seq, h.data, h.event_case
		FROM (
			SELECT origin, version, seq, data, event_case
			FROM ` + streamHistory + `
			WHERE (SELECT ok FROM head) AND shard = $1 AND stream_type = $2 AND stream_id = $3
			  AND ` + notDeletedSQL + `
			  AND version > $4 AND version <= (SELECT v FROM head)
			ORDER BY version ASC
			LIMIT $6
		) h
		ORDER BY kind, version`
	}
	rows, err := s.pool.Query(ctx, q, shard, stream.Type, stream.ID, int64(after), int64(through), limit)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	var resolved uint64
	var records []store.Record
	for rows.Next() {
		var kind int16
		var origin, evCase string
		var ver, seq int64
		var data []byte
		if err := rows.Scan(&kind, &origin, &ver, &seq, &data, &evCase); err != nil {
			return 0, nil, err
		}
		if kind == 0 {
			if ver < 0 {
				return 0, nil, ErrMoving
			}
			resolved = uint64(ver)
			continue
		}
		records = append(records, store.Record{
			Stream:  stream,
			Source:  origin,
			Shard:   shard,
			Version: uint64(ver),
			Seq:     uint64(seq),
			Data:    data,
			Case:    evCase,
		})
	}
	if err := rows.Err(); err != nil {
		return 0, nil, err
	}
	return resolved, records, nil
}

// appendSnapshotSQL stores a snapshot with an append that stands, unless a
// newer version is stored or the stream was deleted.
const appendSnapshotSQL = `INSERT INTO urdr_snapshots (shard, stream_type, stream_id, state_version, version, data, recorded_at)
 SELECT $1, $2, $3, $4, $5, $6, now()
 WHERE NOT EXISTS (SELECT 1 FROM urdr_deleted WHERE shard = $1 AND stream_type = $2 AND stream_id = $3) AND ` + appendGate + `
 ON CONFLICT (shard, stream_type, stream_id, state_version)
 DO UPDATE SET version = excluded.version, data = excluded.data, recorded_at = excluded.recorded_at
 WHERE excluded.version > urdr_snapshots.version`

// Append atomically appends events across one or more streams, applies unique
// claims and any transaction callback, and records the
// command outcome in one SERIALIZABLE transaction.
func (s *Store) Append(ctx context.Context, a store.Append, inline func(context.Context, store.Writer, []store.Record) error) ([]store.Record, error) {
	if len(a.Writes) == 0 {
		return nil, nil
	}
	// Validate and append a single stream in one CTE, including independent
	// metadata. Stateful callbacks use the general path.
	if len(a.Writes) == 1 && len(a.Writes[0].Events) > 0 &&
		a.Outcome == nil && len(a.Uniques) == 0 && len(a.Snapshots) == 0 && inline == nil {
		recs, err := s.appendFast(ctx, a)
		if err == nil && len(recs) > 0 {
			s.announce(coord.NoticeEvents)
		}
		return recs, err
	}

	records, err := s.appendBatch(ctx, a, inline)
	if err == nil && len(records) > 0 {
		s.announce(coord.NoticeEvents)
	}
	return records, err
}

// streamWrite moves a stream's row from version $4 to the version after n
// more events, or makes the row of a new stream. It is how a write with
// events checks the version: it reads no row of urdr_streams. A read of a
// table of few streams scans it all, and under SERIALIZABLE locks it all, so
// that appends to different streams conflict; the conflict path of the unique
// key reaches one row and takes no such lock. It returns no row for a stream
// at another version, and inserted for a stream that had no row, which is
// right only when $4 is 0: the transaction of a refused write rolls back and
// takes the row with it.
func streamWrite(n, at, where string) string {
	return `INSERT INTO urdr_streams (stream_type,stream_id,shard,version,updated_at)
 SELECT $2,$3,$1,$4::INT8+` + n + `::INT8,` + at + where + `
 ON CONFLICT (stream_type,stream_id) DO UPDATE SET shard=EXCLUDED.shard, version=EXCLUDED.version, updated_at=EXCLUDED.updated_at
 WHERE urdr_streams.version=$4
 RETURNING updated_at, (xmax = 0) AS inserted`
}

// streamWritten is whether the streamWrite st wrote the row of the stream the
// write expected.
const streamWritten = `COALESCE((SELECT NOT inserted OR $4 = 0 FROM st), false)`

// appendClaimSQL is outcomeClaimSQL for appendBatch. For a key that was
// free it also says so, in a setting local to the transaction, and answers a
// row whose first column is set. For a taken key it answers the outcome
// recorded under it, for the command sent again, after a first column that is
// null. The read of the outcome is behind a filter PostgreSQL tests once,
// before it looks for the row: a search for the key the statement has just
// claimed would leave a predicate lock on a page of the key's index, and
// commands with other keys would conflict.
const appendClaimSQL = `WITH c AS (` + outcomeClaimSQL + `)
SELECT set_config('urdr.claim', 'true', true), n.*
FROM c LEFT JOIN (SELECT ` + outcomeColumns + ` FROM urdr_commands WHERE false) n ON true
UNION ALL
SELECT NULL, ` + outcomeColumns + ` FROM urdr_commands WHERE key = $1 AND NOT EXISTS (SELECT 1 FROM c)`

// afterClaim scans the columns of appendClaimSQL after its first.
type afterClaim struct{ rows pgx.Rows }

func (r afterClaim) Scan(dest ...any) error {
	return r.rows.Scan(append([]any{new(*string)}, dest...)...)
}

// appendClaimed is true in a command without a key ($5 false) and in one whose
// key appendClaimSQL claimed.
const appendClaimed = `(NOT $5::bool OR current_setting('urdr.claim', true) IS NOT DISTINCT FROM 'true')`

// appendCheck and appendWrite are the check statements of appendBatch, the
// first for a stream the command leaves without events and the second, which
// writes the stream's row for $6 more events, for one with events. They also
// say, in a setting local to the transaction, whether the command may write:
// its key is free and its stream is at the expected version and not deleted.
// The statements sent with them depend on the answer without reading the
// stream row. The statements of a command's second stream (also) depend on
// the answer of the first, and leave it false. The last check statement of a
// batch that is a whole transaction ends with a guard.
func appendCheck(also string, guard appendGuard) string {
	ok := `NOT d.deleted AND v.version = $4` + also
	return `SELECT d.deleted, v.version = $4,
 set_config('urdr.append', (` + ok + ` AND ` + appendClaimed + `)::text, true)` + guard.column(ok) + `
FROM (SELECT EXISTS (SELECT 1 FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3) AS deleted) d,
 (SELECT COALESCE((SELECT version FROM urdr_streams WHERE stream_type=$2 AND stream_id=$3),0) AS version) v`
}

func appendWrite(also string, guard appendGuard) string {
	ok := `NOT d.deleted AND w.written` + also
	return `WITH st AS (` + streamWrite(`$6`, `$7::timestamptz`, ` WHERE `+appendClaimed+also) + `)
SELECT d.deleted, w.written,
 set_config('urdr.append', (` + ok + ` AND ` + appendClaimed + `)::text, true)` + guard.column(ok) + `
FROM (SELECT EXISTS (SELECT 1 FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3) AS deleted) d,
 (SELECT ` + streamWritten + ` AS written) w`
}

// appendRefused begins what a refused command fails with, before whether
// its stream is deleted.
const appendRefused = `urdr: a refused command rolls back (`

// An appendGuard is which refused commands the last check statement of a
// batch fails in, so that PostgreSQL rolls the batch back instead of
// committing it and runs no statement after the check.
type appendGuard int

const (
	// unguarded is the check of a transaction that goes on after the batch:
	// what follows is decided on the statements' answers.
	unguarded appendGuard = iota
	// guardsWrites is the check of a batch with the store's statements alone.
	// A command whose key was taken wrote nothing, its claim included, and
	// every statement after the claim depends on it: its batch commits, so
	// that a command sent again is not a failed statement in PostgreSQL's
	// log.
	guardsWrites
	// guardsAll is the check of a batch that carries the statements of an
	// inline callback. Those do not depend on the claim of a key, and must
	// not be committed for a command whose key was taken either.
	guardsAll
)

// column is the column of a check statement that fails in the commands g
// guards against, those whose streams are not all ok. The failure says
// whether the statement's stream is deleted, since the statement then
// answers no row. The column is evaluated for each row and never while
// planning.
func (g appendGuard) column(ok string) string {
	var refused string
	switch g {
	case unguarded:
		return ""
	case guardsWrites:
		refused = appendClaimed + ` AND NOT (` + ok + `)`
	case guardsAll:
		refused = `NOT (` + ok + ` AND ` + appendClaimed + `)`
	}
	return `,
 CASE WHEN ` + refused + ` THEN ('` + appendRefused + `' || d.deleted::text || ')')::int END`
}

// appendChecks holds the check statements by whether the stream has events,
// whether it is the command's second, and the guard.
var appendChecks = func() (sql [2][2][3]string) {
	for also, gate := range []string{``, ` AND ` + appendGate} {
		for _, guard := range []appendGuard{unguarded, guardsWrites, guardsAll} {
			sql[0][also][guard] = appendCheck(gate, guard)
			sql[1][also][guard] = appendWrite(gate, guard)
		}
	}
	return sql
}()

// appendEventsSQL assigns one stream's shard sequences and writes its events
// in a single statement, so they need no result of an earlier one. It writes only when the check statement before it accepted the stream
// (appendGate), as the unique statements of the batch do: a stale
// command then does not queue behind other writers for locks it would only
// roll back. The shard counter is reached through its unique key: a plain UPDATE can
// become a sequential scan and lock every shard's counter under SERIALIZABLE.
// Its text does not depend on the number of events.
const appendEventsSQL = `WITH s AS (
 INSERT INTO urdr_shards (shard, seq)
 SELECT $1, $5 WHERE ` + appendGate + `
 ON CONFLICT (shard) DO UPDATE SET seq = urdr_shards.seq + EXCLUDED.seq
 RETURNING shard, seq
), ins AS (
 INSERT INTO urdr_events
  (shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
   command, run_id, caused_by, correlation_id, actor, trace_parent)
 SELECT s.shard, s.seq - $5 + ev.ord, $2, $3, $4 + ev.ord, ev.event_case, ev.data, $15::timestamptz,
        $9, $10, $11, $12, $13, $14
 FROM s CROSS JOIN UNNEST($6::INT8[], $7::TEXT[], $8::BYTEA[]) AS ev(ord, event_case, data)
)`

// appendToken is the command's token up to the statement of s: the last
// sequence the statement assigned, after those of the shards before it that
// appendTokenSQL kept. A command's statements assign their sequences in the
// order of their shards, as store.FormatToken writes them.
const appendToken = `COALESCE(NULLIF(current_setting('urdr.token', true), '') || ',', '') || s.shard::text || ':' || s.seq::text`

// appendSeqSQL and appendTokenSQL end appendEventsSQL with the last sequence
// it assigned; the second also keeps the token, in a setting local to the
// transaction, for the statement of the command's other shard.
const (
	appendSeqSQL   = ` SELECT seq, now() FROM s`
	appendTokenSQL = ` SELECT seq, now(), set_config('urdr.token', ` + appendToken + `, true) FROM s`
)

// appendOutcomeSQL completes appendEventsSQL with the command's outcome, whose
// token names the last sequence of each shard the command wrote to.
const appendOutcomeSQL = `, cmd AS (
 INSERT INTO urdr_commands (key, stream_type, stream_id, second_type, second_id,
  version, second_ver, command, token, rejection, recorded_at, request_hash)
 SELECT $16, $17, $18, $19, $20, $21, $22, $23, ` + appendToken + `, $24, now(), $25 FROM s
 ON CONFLICT (key) DO UPDATE SET stream_type = EXCLUDED.stream_type, stream_id = EXCLUDED.stream_id, second_type = EXCLUDED.second_type, second_id = EXCLUDED.second_id, version = EXCLUDED.version, second_ver = EXCLUDED.second_ver, command = EXCLUDED.command, token = EXCLUDED.token, rejection = EXCLUDED.rejection, recorded_at = EXCLUDED.recorded_at, request_hash = EXCLUDED.request_hash
)`

// appendBatch appends to one stream or two. The key claim, the streams'
// validation, the sequences, the events, the unique claims and the
// outcome travel as one batch that is its own transaction, one round trip in
// all; what an inline callback executes travels with them (appendInline).
// Every statement is sent before the first answer arrives,
// so a refused claim or a stale version is reported from its own result, and
// the transaction rolls back whatever the later statements did or failed to
// do. Stream rows are written in the order of the streams' types and ids and
// sequences assigned in the order of the shards, so that commands on the
// same streams or shards wait for each other in one order.
func (s *Store) appendBatch(ctx context.Context, a store.Append, inline func(context.Context, store.Writer, []store.Record) error) ([]store.Record, error) {
	keyed := a.Outcome != nil && a.Outcome.Key != ""
	shards := make([]int16, len(a.Writes))
	checks := make([]int, len(a.Writes))
	var writes []int
	for i, w := range a.Writes {
		shards[i], checks[i] = store.Shard(w.Stream, s.shards), i
		if len(w.Events) > 0 {
			writes = append(writes, i)
		}
	}
	slices.SortFunc(checks, func(i, j int) int {
		x, y := a.Writes[i].Stream, a.Writes[j].Stream
		return cmp.Or(cmp.Compare(x.Type, y.Type), cmp.Compare(x.ID, y.ID))
	})
	slices.SortStableFunc(writes, func(i, j int) int { return cmp.Compare(shards[i], shards[j]) })
	// moved is the shards whose sequence the append moves, those of its
	// streams with events.
	moved := make([]int16, len(writes))
	for n, i := range writes {
		moved[n] = shards[i]
	}
	perWrite := make([][]store.Record, len(a.Writes))
	at := s.recordedNow()
	// records is the records of a write whose first event has the sequence
	// first, or none yet when first is 0.
	records := func(i int, first uint64, storedAt time.Time) []store.Record {
		w := a.Writes[i]
		recs := make([]store.Record, len(w.Events))
		for j, ev := range w.Events {
			recs[j] = store.Record{Stream: w.Stream, Version: w.Expected + uint64(j) + 1,
				Shard: shards[i], RecordedAt: at, StoredAt: storedAt,
				Data: ev.Data, Case: ev.Case, TraceContext: a.TraceContext, Metadata: a.Metadata, Decoded: ev.Decoded}
			if first > 0 {
				recs[j].Seq = first + uint64(j)
			}
		}
		return recs
	}
	// No stream row or outcome trigger fires for an unkeyed decision
	// without events. Lock its bucket in the same transaction, including
	// when only the inline callback has writes.
	lockOwner := s.cellReads.Load() && len(checks) == 1 && len(writes) == 0 && !keyed
	queue := func(guard appendGuard) func(*pgx.Batch) {
		return func(batch *pgx.Batch) {
			if len(checks) > 1 {
				// Fail inside the batch so even a pipelined commit rolls back.
				batch.Queue(`DO $$ BEGIN
 IF EXISTS (SELECT FROM urdr_meta WHERE key='partition_cell') THEN
  RAISE EXCEPTION 'urdr: movable cells require single-stream commands';
 END IF;
END $$`)
			}
			if lockOwner {
				ref := a.Writes[0].Stream
				batch.Queue(`SELECT urdr_lock_owner($1,$2)`, ref.Type, ref.ID)
			}
			if keyed {
				batch.Queue(appendClaimSQL, a.Outcome.Key, outcomeCutoff(a.Retention))
			}
			for n, i := range checks {
				w := a.Writes[i]
				sql := appendChecks[min(len(w.Events), 1)][min(n, 1)][unguarded]
				if n == len(checks)-1 {
					sql = appendChecks[min(len(w.Events), 1)][min(n, 1)][guard]
				}
				if len(w.Events) > 0 {
					batch.Queue(sql, shards[i], w.Stream.Type, w.Stream.ID, int64(w.Expected), keyed, int64(len(w.Events)), at)
				} else {
					batch.Queue(sql, shards[i], w.Stream.Type, w.Stream.ID, int64(w.Expected), keyed)
				}
			}
			for n, i := range writes {
				w := a.Writes[i]
				ords := make([]int64, len(w.Events))
				cases := make([]string, len(w.Events))
				datas := make([][]byte, len(w.Events))
				for j, ev := range w.Events {
					ords[j], cases[j], datas[j] = int64(j+1), ev.Case, ev.Data
				}
				query := appendEventsSQL
				args := []any{shards[i], w.Stream.Type, w.Stream.ID, int64(w.Expected), int64(len(w.Events)), ords, cases, datas,
					a.Metadata.Command, a.Metadata.RunID, a.Metadata.CausedBy.String(), a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext, at}
				switch last := n == len(writes)-1; {
				case last && keyed:
					query += appendOutcomeSQL + appendSeqSQL
					args = append(args, outcomeArgs(*a.Outcome)...)
				case last:
					query += appendSeqSQL
				case shards[writes[n+1]] != shards[i]:
					// The last statement of its shard: its sequence is in the token.
					query += appendTokenSQL
				default:
					query += appendSeqSQL
				}
				batch.Queue(query, args...)
			}
			if keyed && len(writes) == 0 {
				queueOutcome(batch, *a.Outcome)
			}
			queueUniques(batch, a.Uniques, appendGate)
			for _, w := range a.Snapshots {
				batch.Queue(appendSnapshotSQL, store.Shard(w.Stream, s.shards), w.Stream.Type, w.Stream.ID, w.StateVersion, int64(w.Snapshot.Version), w.Snapshot.Data)
			}
		}
	}
	// read reads the results of the statements queue queued with guard, of
	// which the batch has more results after.
	read := func(guard appendGuard) func(br pgx.BatchResults, more int) error {
		return func(br pgx.BatchResults, more int) error {
			clear(perWrite)
			if len(checks) > 1 || lockOwner {
				more--
				if _, err := br.Exec(); err != nil {
					return err
				}
			}
			if keyed {
				more--
				if err := readAppendClaim(br); err != nil {
					return err
				}
			}
			for n := range checks {
				more--
				if err := readAppendCheck(br.QueryRow(), guard != unguarded && n == len(checks)-1); err != nil {
					return err
				}
			}
			for n, i := range writes {
				more--
				w := a.Writes[i]
				var endSeq int64
				var storedAt time.Time
				dest := []any{&endSeq, &storedAt}
				if n < len(writes)-1 && shards[writes[n+1]] != shards[i] {
					dest = append(dest, new(string))
				}
				if err := br.QueryRow().Scan(dest...); err != nil {
					return err
				}
				perWrite[i] = records(i, uint64(endSeq)-uint64(len(w.Events))+1, storedAt)
			}
			for range more {
				if _, err := br.Exec(); err != nil {
					return err
				}
			}
			return nil
		}
	}
	var err error
	if inline == nil {
		err = retryTx(ctx, func() error {
			return s.inTurn(ctx, moved, func() error { return s.batchTx(ctx, queue(guardsWrites), read(guardsWrites)) })
		})
	} else {
		err = retryTx(ctx, func() error {
			return s.appendInline(ctx, moved, queue, read, inline, func() []store.Record {
				unconfirmed := make([][]store.Record, len(a.Writes))
				for i := range a.Writes {
					unconfirmed[i] = records(i, 0, time.Time{})
				}
				return slices.Concat(unconfirmed...)
			}, func() []store.Record { return slices.Concat(perWrite...) })
		})
	}
	if err != nil {
		return nil, err
	}
	return slices.Concat(perWrite...), nil
}

// readAppendClaim returns the recorded outcome as an error if the key was taken.
func readAppendClaim(br pgx.BatchResults) error {
	rows, err := br.Query()
	if err != nil {
		return err
	}
	if !rows.Next() {
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		return errors.Join(store.ErrDuplicateCommand, pgx.ErrNoRows)
	}
	if rows.RawValues()[0] == nil {
		taken, _, err := scanOutcome(afterClaim{rows})
		rows.Close()
		if err != nil {
			return errors.Join(store.ErrDuplicateCommand, err)
		}
		return &store.DuplicateCommandError{Outcome: taken}
	}
	rows.Close()
	return rows.Err()
}

// readAppendCheck translates both a refused row and a guard failure into the stream error.
func readAppendCheck(row pgx.Row, guarded bool) error {
	var deleted, expected bool
	var accepted string
	dest := []any{&deleted, &expected, &accepted}
	if guarded {
		dest = append(dest, new(*int32))
	}
	if err := row.Scan(dest...); err != nil {
		var refused *pgconn.PgError
		if _, reason, found := strings.Cut(err.Error(), appendRefused); found && errors.As(err, &refused) {
			if strings.HasPrefix(reason, "true") {
				return store.ErrDeleted
			}
			return store.ErrVersionConflict
		}
		return err
	}
	if deleted {
		return store.ErrDeleted
	}
	if !expected {
		return store.ErrVersionConflict
	}
	return nil
}

const appendGate = `current_setting('urdr.append', true) = 'true'`

// queueUniques queues the releases and claims of unique values, each
// depending on gate when one is given.
func queueUniques(batch *pgx.Batch, uniques []store.UniqueOp, gate string) {
	and, where := "", ""
	if gate != "" {
		and, where = " AND "+gate, " WHERE "+gate
	}
	release := `DELETE FROM urdr_unique WHERE namespace = $1 AND value = $2 AND stream_type = $3 AND stream_id = $4` + and
	for _, u := range uniques {
		if u.ReleaseAll {
			batch.Queue(
				`DELETE FROM urdr_unique WHERE stream_type = $1 AND stream_id = $2 AND namespace = $3`+and,
				u.Stream.Type, u.Stream.ID, u.Namespace,
			)
		}
		for _, v := range u.Release {
			batch.Queue(release, u.Namespace, v, u.Stream.Type, u.Stream.ID)
		}
		for _, v := range u.Claim {
			// Re-claiming a value already owned by the same stream is idempotent,
			// while claiming a value owned by another stream still triggers 23505.
			batch.Queue(release, u.Namespace, v, u.Stream.Type, u.Stream.ID)
			batch.Queue(
				`INSERT INTO urdr_unique (namespace, value, stream_type, stream_id) SELECT $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT`+where,
				u.Namespace, v, u.Stream.Type, u.Stream.ID,
			)
		}
	}
}

// appendFast validates a single stream and assigns its shard sequence in one
// statement.
func (s *Store) appendFast(ctx context.Context, a store.Append) ([]store.Record, error) {
	w := a.Writes[0]
	sh := store.Shard(w.Stream, s.shards)
	n := int64(len(w.Events))
	var query string
	var args []any
	if n == 1 {
		ev := w.Events[0]
		query = `
				WITH
					del AS (SELECT 1 FROM urdr_deleted WHERE shard = $1 AND stream_type = $2 AND stream_id = $3),
					st AS (` + streamWrite(`1`, `$13::timestamptz`, ` WHERE NOT EXISTS (SELECT 1 FROM del)`) + `),
					s AS (
						INSERT INTO urdr_shards (shard, seq)
						SELECT $1, 1 FROM st WHERE ` + appendFastWritten + `
						ON CONFLICT (shard) DO UPDATE SET seq = urdr_shards.seq + EXCLUDED.seq
						RETURNING seq
					),
					ins AS (
						INSERT INTO urdr_events
							(shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
							 command, run_id, caused_by, correlation_id, actor, trace_parent)
						SELECT $1, s.seq, $2, $3, $4 + 1, $5, $6, st.updated_at,
						       $7, $8, $9, $10, $11, $12
						FROM s CROSS JOIN st
						RETURNING seq, recorded_at
					)`
		args = []any{sh, w.Stream.Type, w.Stream.ID, int64(w.Expected), ev.Case, ev.Data,
			a.Metadata.Command, a.Metadata.RunID, a.Metadata.CausedBy.String(), a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext, s.recordedNow()}
	} else {
		ords := make([]int64, n)
		cases := make([]string, n)
		datas := make([][]byte, n)
		for i, ev := range w.Events {
			ords[i], cases[i], datas[i] = int64(i+1), ev.Case, ev.Data
		}
		query = `
			WITH
				del AS (SELECT 1 FROM urdr_deleted WHERE shard = $1 AND stream_type = $2 AND stream_id = $3),
				st AS (` + streamWrite(`$5`, `$15::timestamptz`, ` WHERE NOT EXISTS (SELECT 1 FROM del)`) + `),
				s AS (
					INSERT INTO urdr_shards (shard, seq)
					SELECT $1, $5 FROM st WHERE ` + appendFastWritten + `
					ON CONFLICT (shard) DO UPDATE SET seq = urdr_shards.seq + EXCLUDED.seq
					RETURNING seq
				),
				ev(ord, event_case, data) AS (
					SELECT * FROM UNNEST($6::INT8[], $7::TEXT[], $8::BYTEA[])
				),
				ins AS (
					INSERT INTO urdr_events
						(shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
						 command, run_id, caused_by, correlation_id, actor, trace_parent)
					SELECT $1, s.seq - $5 + ev.ord, $2, $3, $4 + ev.ord, ev.event_case, ev.data, st.updated_at,
					       $9, $10, $11, $12, $13, $14
					FROM s CROSS JOIN st CROSS JOIN ev
					RETURNING seq, recorded_at
				)`
		args = []any{sh, w.Stream.Type, w.Stream.ID, int64(w.Expected), n, ords, cases, datas,
			a.Metadata.Command, a.Metadata.RunID, a.Metadata.CausedBy.String(), a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext, s.recordedNow()}
	}
	var isDel bool
	var endSeq *int64
	var recordedAt *time.Time
	var storedAt time.Time
	scan := func(row pgx.Row) error {
		return row.Scan(&isDel, &endSeq, &recordedAt, &storedAt)
	}
	validate := func() error {
		if isDel {
			return store.ErrDeleted
		}
		if endSeq == nil {
			return store.ErrVersionConflict
		}
		return nil
	}
	query += appendResultSQL(n)
	err := retryTx(ctx, func() error {
		return s.inTurn(ctx, []int16{sh}, func() error {
			return s.batchTx(ctx, func(batch *pgx.Batch) {
				batch.Queue(query, args...)
			}, func(br pgx.BatchResults, _ int) error {
				return scan(br.QueryRow())
			})
		})
	})
	if err == nil {
		err = validate()
	}
	if isNoSuchStream(err) {
		return nil, store.ErrVersionConflict
	}
	if err != nil {
		return nil, err
	}
	records := make([]store.Record, n)
	startSeq := uint64(*endSeq - n + 1)
	for i, ev := range w.Events {
		records[i] = store.Record{Stream: w.Stream, Version: w.Expected + uint64(i) + 1,
			Shard: sh, Seq: startSeq + uint64(i), RecordedAt: *recordedAt, StoredAt: storedAt,
			Data: ev.Data, Case: ev.Case, TraceContext: a.TraceContext, Metadata: a.Metadata, Decoded: ev.Decoded}
	}
	return records, nil
}

// recordedNow is the time an append records its events at: this process's,
// which an inline callback called before the append is sent has to know
// before PostgreSQL answers, to the microsecond PostgreSQL keeps.
func (s *Store) recordedNow() time.Time {
	if s.now != nil {
		return s.now().UTC().Truncate(time.Microsecond)
	}
	return time.Now().UTC().Truncate(time.Microsecond)
}

// appendFastWritten is true of the stream row appendFast's statement wrote. A
// row made for a stream that was expected to have events fails the statement:
// nothing after it can take the row back, since the batch commits with
// it. The cast reads the row, so it is evaluated for such a row only and
// never while planning.
const appendFastWritten = `(NOT st.inserted OR $4 = 0 OR ('` + noSuchStream + ` (' || st.inserted::text || ')')::int = 0)`

// noSuchStream begins the message of the error appendFastWritten fails with.
const noSuchStream = `urdr: the expected stream has no events`

// isNoSuchStream reports whether err is the failure of appendFastWritten.
func isNoSuchStream(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22P02" && strings.Contains(pgErr.Message, noSuchStream)
}

func appendResultSQL(n int64) string {
	if n == 1 {
		return ` SELECT EXISTS (SELECT 1 FROM del),
   (SELECT seq FROM ins), (SELECT recorded_at FROM ins), now()`
	}
	return ` SELECT EXISTS (SELECT 1 FROM del),
  (SELECT MAX(seq) FROM ins), (SELECT MIN(recorded_at) FROM ins), now()`
}

// Delete removes a stream's events, snapshots, steps, unique claims, and
// stream row, and marks it deleted. Under PostgreSQL SERIALIZABLE, concurrent
// Append and Delete on the same stream strictly serialize.
func (s *Store) Delete(ctx context.Context, stream store.StreamRef, followers []string) error {
	shard := store.Shard(stream, s.shards)
	return s.runTx(ctx, func(tx pgx.Tx) error {
		var maxSeq int64
		if err := tx.QueryRow(ctx, `
			SELECT COALESCE(MAX(seq), 0) FROM urdr_events
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3`,
			shard, stream.Type, stream.ID,
		).Scan(&maxSeq); err != nil {
			return err
		}
		if maxSeq > 0 && len(followers) > 0 {
			for _, f := range followers {
				var fSeq int64
				err := tx.QueryRow(ctx,
					`SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2`,
					f, shard,
				).Scan(&fSeq)
				if errors.Is(err, pgx.ErrNoRows) {
					fSeq = 0
				} else if err != nil {
					return err
				}
				if fSeq < maxSeq {
					return store.ErrBehind
				}
			}
		}
		var batch pgx.Batch
		batch.Queue(`
			DELETE FROM urdr_steps
			WHERE shard = $1 AND seq IN (
				SELECT seq FROM urdr_events WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
			)`, shard, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_events WHERE shard = $1 AND stream_type = $2 AND stream_id = $3`,
			shard, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_imports WHERE shard = $1 AND stream_type = $2 AND stream_id = $3`, shard, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_snapshots WHERE shard = $1 AND stream_type = $2 AND stream_id = $3`,
			shard, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_streams WHERE stream_type = $1 AND stream_id = $2`,
			stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_unique WHERE stream_type = $1 AND stream_id = $2`,
			stream.Type, stream.ID)
		batch.Queue(`
			INSERT INTO urdr_deleted (shard, stream_type, stream_id, deleted_at)
			VALUES ($1, $2, $3, now()) ON CONFLICT (shard, stream_type, stream_id) DO UPDATE SET deleted_at = EXCLUDED.deleted_at `,
			shard, stream.Type, stream.ID)
		br := tx.SendBatch(ctx, &batch)
		for range batch.Len() {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return err
			}
		}
		return br.Close()
	})
}

// rejectSQL records a rejection under a key, in one statement: the key
// decides between two writers, and only a record older than the retention
// ($12) gives way. It records nothing unless the streams of the outcome are
// at the versions the rejection was decided on, where $13 and $15 say that
// one is named. It answers whether they were and whether it recorded.
const rejectSQL = `WITH fresh AS (
 SELECT (NOT $13::bool OR COALESCE((SELECT version FROM urdr_streams WHERE stream_type = $2 AND stream_id = $3), 0) = $14::int8)
    AND (NOT $15::bool OR COALESCE((SELECT version FROM urdr_streams WHERE stream_type = $4 AND stream_id = $5), 0) = $16::int8) AS ok
), ins AS (
 INSERT INTO urdr_commands (key, stream_type, stream_id, second_type, second_id,
  version, second_ver, command, rejection, request_hash, token, recorded_at)
 SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now() FROM fresh WHERE fresh.ok
 ON CONFLICT (key) DO UPDATE SET stream_type = EXCLUDED.stream_type, stream_id = EXCLUDED.stream_id, second_type = EXCLUDED.second_type, second_id = EXCLUDED.second_id, version = EXCLUDED.version, second_ver = EXCLUDED.second_ver, command = EXCLUDED.command, rejection = EXCLUDED.rejection, request_hash = EXCLUDED.request_hash, token = EXCLUDED.token, recorded_at = EXCLUDED.recorded_at
 WHERE $12::timestamptz IS NOT NULL AND urdr_commands.recorded_at < $12
 RETURNING key
)
SELECT fresh.ok, EXISTS (SELECT 1 FROM ins) FROM fresh`

// Reject records a rejected command outcome under o.Key, in one round trip:
// the statement that records it, and the read of the outcome that a key
// already taken is refused with. With at the record depends on the streams'
// versions.
func (s *Store) Reject(ctx context.Context, o store.Outcome, at []store.StreamVersion, retention time.Duration) error {
	args := append(outcomeArgs(o), o.Token, outcomeCutoff(retention), false, int64(0), false, int64(0))
	for _, v := range at {
		for i, named := range o.Streams {
			if i < 2 && named.Stream == v.Stream {
				args[12+2*i], args[13+2*i] = true, int64(v.Version)
			}
		}
	}
	var batch pgx.Batch
	batch.Queue(rejectSQL, args...)
	batch.Queue(`SELECT `+outcomeColumns+` FROM urdr_commands WHERE key = $1`, o.Key)
	br := s.pool.SendBatch(ctx, &batch)
	defer func() { _ = br.Close() }()
	var fresh, recorded bool
	if err := br.QueryRow().Scan(&fresh, &recorded); err != nil {
		return err
	}
	if recorded {
		return br.Close()
	}
	taken, recordedAt, err := scanOutcome(br.QueryRow())
	switch {
	case err == nil && (retention <= 0 || time.Since(recordedAt) <= retention):
		return &store.DuplicateCommandError{Outcome: taken}
	case err != nil && !errors.Is(err, pgx.ErrNoRows):
		return err
	case !fresh:
		return store.ErrVersionConflict
	}
	// Another command holds the key and has not recorded its outcome yet.
	return store.ErrDuplicateCommand
}

// Outcome returns the recorded outcome for key within retention.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	o, recordedAt, err := scanOutcome(s.pool.QueryRow(ctx, `SELECT `+outcomeColumns+` FROM urdr_commands WHERE key = $1`, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Outcome{}, false, nil
	}
	if err != nil {
		return store.Outcome{}, false, err
	}
	if retention > 0 && time.Since(recordedAt) > retention {
		return store.Outcome{}, false, nil
	}
	return o, true, nil
}

// OutcomeFor returns the recorded outcome for key in the same lock-free MVCC
// snapshot as stream's active partition ownership check when cellReads is enabled.
func (s *Store) OutcomeFor(ctx context.Context, stream store.StreamRef, key string, retention time.Duration) (store.Outcome, bool, error) {
	if !s.cellReads.Load() {
		return s.Outcome(ctx, key, retention)
	}
	var active bool
	var k, st1, id1, st2, id2, cmd, tok *string
	var v1, v2 *int64
	var rej, reqHash []byte
	var recordedAt *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT `+activePartitionSQL+`,
		       c.key, c.stream_type, c.stream_id, c.second_type, c.second_id,
		       c.version, c.second_ver, c.command, c.token, c.rejection, c.recorded_at, c.request_hash
		FROM (SELECT 1) AS _
		LEFT JOIN urdr_commands c ON c.key = $1`,
		key, stream.Type, stream.ID,
	).Scan(&active, &k, &st1, &id1, &st2, &id2, &v1, &v2, &cmd, &tok, &rej, &recordedAt, &reqHash)
	if err != nil {
		return store.Outcome{}, false, err
	}
	if !active {
		return store.Outcome{}, false, ErrMoving
	}
	if k == nil {
		return store.Outcome{}, false, nil
	}
	if retention > 0 && recordedAt != nil && time.Since(*recordedAt) > retention {
		return store.Outcome{}, false, nil
	}
	o := store.Outcome{
		Key:         *k,
		Command:     *cmd,
		Token:       *tok,
		Rejection:   rej,
		RequestHash: reqHash,
	}
	if st1 != nil && *st1 != "" {
		o.Streams = append(o.Streams, store.StreamVersion{Stream: store.StreamRef{Type: *st1, ID: *id1}, Version: uint64(*v1)})
	}
	if st2 != nil && *st2 != "" {
		o.Streams = append(o.Streams, store.StreamVersion{Stream: store.StreamRef{Type: *st2, ID: *id2}, Version: uint64(*v2)})
	}
	return o, true, nil
}

const outcomeColumns = `key, stream_type, stream_id, second_type, second_id,
 version, second_ver, command, token, rejection, recorded_at, request_hash`

// scanOutcome reads a row of outcomeColumns.
func scanOutcome(row pgx.Row) (o store.Outcome, recordedAt time.Time, err error) {
	var st1, id1, st2, id2 string
	var v1, v2 int64
	if err := row.Scan(&o.Key, &st1, &id1, &st2, &id2, &v1, &v2, &o.Command, &o.Token, &o.Rejection, &recordedAt, &o.RequestHash); err != nil {
		return store.Outcome{}, time.Time{}, err
	}
	if st1 != "" {
		o.Streams = append(o.Streams, store.StreamVersion{Stream: store.StreamRef{Type: st1, ID: id1}, Version: uint64(v1)})
	}
	if st2 != "" {
		o.Streams = append(o.Streams, store.StreamVersion{Stream: store.StreamRef{Type: st2, ID: id2}, Version: uint64(v2)})
	}
	return o, recordedAt, nil
}

// Purge deletes expired command outcomes older than retention.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	if retention <= 0 {
		return nil
	}
	cutoff := time.Now().Add(-retention)
	// A purge is an hour after the last, and a pool keeps a connection no
	// longer by default: preparing the statement would be a round trip
	// for each purge.
	_, err := s.pool.Exec(ctx, `DELETE FROM urdr_commands WHERE recorded_at < $1`, once, cutoff)
	return err
}

// LookupUnique resolves a claimed value in namespace to its owning stream.
func (s *Store) LookupUnique(ctx context.Context, namespace, value string) (store.StreamRef, bool, error) {
	var ref store.StreamRef
	err := s.pool.QueryRow(ctx,
		`SELECT stream_type, stream_id FROM urdr_unique WHERE namespace = $1 AND value = $2`,
		namespace, value,
	).Scan(&ref.Type, &ref.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.StreamRef{}, false, nil
	}
	if err != nil {
		return store.StreamRef{}, false, err
	}
	return ref, true, nil
}

// outcomeClaimSQL reserves a key inside the outcome's transaction. An insert
// avoids the broad predicate locks of reading an absent key before writing it.
// The complete outcome replaces this reservation before commit.
const outcomeClaimSQL = `INSERT INTO urdr_commands (key) VALUES ($1)
 ON CONFLICT (key) DO UPDATE SET recorded_at = EXCLUDED.recorded_at
 WHERE $2::timestamptz IS NOT NULL AND urdr_commands.recorded_at < $2
 RETURNING key`

func outcomeCutoff(retention time.Duration) *time.Time {
	if retention <= 0 {
		return nil
	}
	at := time.Now().Add(-retention)
	return &at
}

// outcomeArgs returns o's columns without its token and time: key, the two
// streams and their versions, command, rejection and request hash.
func outcomeArgs(o store.Outcome) []any {
	var st1, id1, st2, id2 string
	var v1, v2 int64
	if len(o.Streams) > 0 {
		st1, id1, v1 = o.Streams[0].Stream.Type, o.Streams[0].Stream.ID, int64(o.Streams[0].Version)
	}
	if len(o.Streams) > 1 {
		st2, id2, v2 = o.Streams[1].Stream.Type, o.Streams[1].Stream.ID, int64(o.Streams[1].Version)
	}
	return []any{o.Key, st1, id1, st2, id2, v1, v2, o.Command, o.Rejection, bytesOrEmpty(o.RequestHash)}
}

// queueOutcome queues the record of the outcome o of a command without
// events at the transaction's time. It records nothing for a refused
// command.
func queueOutcome(batch *pgx.Batch, o store.Outcome) {
	batch.Queue(`
		INSERT INTO urdr_commands (key, stream_type, stream_id, second_type, second_id,
			 version, second_ver, command, rejection, request_hash, token, recorded_at)
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now() WHERE `+appendGate+` ON CONFLICT (key) DO UPDATE SET stream_type = EXCLUDED.stream_type, stream_id = EXCLUDED.stream_id, second_type = EXCLUDED.second_type, second_id = EXCLUDED.second_id, version = EXCLUDED.version, second_ver = EXCLUDED.second_ver, command = EXCLUDED.command, token = EXCLUDED.token, rejection = EXCLUDED.rejection, recorded_at = EXCLUDED.recorded_at, request_hash = EXCLUDED.request_hash `,
		append(outcomeArgs(o), o.Token)...,
	)
}

func bytesOrEmpty(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// appendInline is one attempt of an append with an inline callback. The
// callback runs before the append is sent, with the records as they will be
// but for their sequences (unconfirmed), and what it executed travels with
// the append: one round trip in all. The check then fails in every refused
// command, one whose key was taken too (guardsAll), since what the callback
// executed must not be committed.
//
// A callback that reads, or takes pgx's transaction, has the append sent at
// that moment and goes on in its transaction, whose COMMIT follows; so that
// a refused append is told from the callback's own failures, the callback of
// one runs on in a transaction that rolls back. A callback that fails, or
// asks for the sequences (store.ErrUnconfirmed), is called again in the
// transaction of the append, once that is confirmed, with the records it
// stored.
func (s *Store) appendInline(ctx context.Context, moved []int16, queues func(appendGuard) func(*pgx.Batch), reads func(appendGuard) func(br pgx.BatchResults, statements int) error,
	inline func(context.Context, store.Writer, []store.Record) error, unconfirmed, confirmed func() []store.Record) error {
	queue, read := queues(unguarded), reads(unguarded)
	var conn *pgxpool.Conn
	var refused error
	release := func() {
		if conn != nil {
			rollbackUnlessIdle(ctx, conn)
			conn.Release()
			conn = nil
		}
	}
	defer release()
	kept := &inlineTx{ctx: ctx}
	kept.begin = func(ctx context.Context) error {
		c, err := s.pool.Acquire(ctx)
		if err != nil {
			return err
		}
		conn = c
		refused = begin(ctx, c, queue, read)
		kept.tx = &begunTx{conn: c.Conn()}
		return nil
	}
	again := func() error {
		release()
		return s.begunTx(ctx, queue, read, func(tx pgx.Tx) error {
			kept := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx}
			if err := kept.run(func() error { return inline(ctx, kept, confirmed()) }); err != nil {
				return err
			}
			// What the callback executed travels with COMMIT.
			return tx.(*begunTx).commitWith(ctx, kept.take(), readKept)
		})
	}
	early := unconfirmed()
	if len(early) == 0 {
		// Without an event there is nothing to tell the callback before the
		// append stands, and nothing by which it could tell.
		return again()
	}
	err := kept.run(func() error { return inline(ctx, kept, early) })
	switch {
	case kept.begin != nil && err == nil:
		// The callback has run and has sent nothing: the append and what it
		// executed are one round trip, which takes the shards' turns. An
		// append whose callback goes on in its transaction takes none, since
		// the callback may send appends of its own.
		batch := kept.take()
		return s.inTurn(ctx, moved, func() error {
			return s.batchTx(ctx, func(b *pgx.Batch) {
				queues(guardsAll)(b)
				for _, q := range batch.QueuedQueries {
					b.Queue(q.SQL, q.Arguments...)
				}
			}, reads(guardsAll))
		})
	case kept.begin != nil:
		return again()
	case kept.tx == nil:
		// The append could not be sent.
		return err
	case refused != nil:
		return refused
	case errors.Is(err, store.ErrUnconfirmed):
		return again()
	case err != nil:
		return err
	}
	return kept.tx.(*begunTx).commitWith(ctx, kept.take(), readKept)
}
