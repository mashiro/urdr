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
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

var (
	errVersionConflict  = errors.New("urdr: the stream has moved on")
	errDuplicateCommand = errors.New("urdr: the command's key is already recorded")
	errDeleted          = errors.New("urdr: the stream was deleted")
)

// streamAppend holds the version check and events for one stream in a batch.
type streamAppend struct {
	Stream   store.StreamRef
	Expected uint64
	Events   []store.NewEvent
}

// appendRequest is what a command appends atomically.
type appendRequest struct {
	proofKey, proof []byte
	Writes          []streamAppend
	Uniques         []store.UniqueOp
	// Rows is the request whose rows go to the lists.
	Rows *v.CommitAtomicRequest
	// Outdated has the rows that the command does not make.
	Outdated []emission.Outdated
	// Reads has the rows that the command was decided on.
	Reads []*v.RowsRead
	// Snapshots are stored with the events, each unless a newer version is
	// already stored for its StateVersion, or not at all.
	Snapshots    []store.SnapshotWrite
	Outcome      *outcome
	Prepared     bool
	TraceContext string
	Metadata     store.Metadata
	// Emission is the version of the emission contract that allows the append.
	// Zero is for an append that no contract has to allow.
	Emission uint64
}

// outcome is what a command with a command ID decided.
type outcome struct {
	// RequestHash binds an idempotency key to an immutable command payload.
	RequestHash []byte
	Key         string
	Streams     []streamVersion
	Command     string
	// Epoch is the epoch of the database at the commit.
	Epoch     string
	Rejection []byte
	// TokenExpires is the end of the query period of the command's token. A
	// replay does not move it.
	TokenExpires time.Time
	Expires      time.Time
	DecideBefore time.Time
	// Source is set for an effect. The purge asks whether the handler has passed
	// the event. Without Streams, the effect began as a request to another
	// application (cellatomic.SentEffect), and Command is that of the request.
	Source *effectSource
}

// effectSource is the event of an effect and the handler that sent it.
type effectSource struct {
	Event        eventKey
	ProcessingID string
}

// streamVersion is where a command left one stream.
type streamVersion struct {
	Stream  store.StreamRef
	Version uint64
	// Events is how many events the command appended to the stream. Seq is the
	// sequence of the last one in its shard, or zero without events.
	Events, Seq uint64
}

// duplicateCommandError is errDuplicateCommand with the outcome
// recorded under the command's key, so that the caller need not read it.
type duplicateCommandError struct{ Outcome outcome }

func (*duplicateCommandError) Error() string { return errDuplicateCommand.Error() }

// Is reports that the error is errDuplicateCommand.
func (*duplicateCommandError) Is(target error) bool { return target == errDuplicateCommand }

// Load streams a stream's events in version order (or newest first).
func (s *database) Load(ctx context.Context, stream store.StreamRef, r store.Range) iter.Seq2[event, error] {
	return func(yield func(event, error) bool) {
		after := int64(min(r.After, math.MaxInt64))
		shard := s.shard(stream)
		before := int64(0)
		if r.Before > 0 && r.Before <= math.MaxInt64 {
			before = int64(r.Before)
		}
		order := "ASC"
		if r.Newest {
			order = "DESC"
		}
		limitSQL := ""
		args := []any{shard, stream.Type, stream.ID, after, before}
		if r.Limit > 0 {
			limitSQL = " LIMIT $6"
			args = append(args, r.Limit)
		}
		var q string
		if r.DataOnly {
			q = `SELECT version, seq, data, event_case, epoch FROM urdr_events
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND version > $4 AND ($5::INT8 = 0 OR version < $5) AND ` + s.inEpoch() + `
				ORDER BY version ` + order + limitSQL
		} else {
			q = `SELECT version, seq, data, event_case, epoch, recorded_at,
				        command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
				FROM urdr_events
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND version > $4 AND ($5::INT8 = 0 OR version < $5) AND ` + s.inEpoch() + `
				ORDER BY version ` + order + limitSQL
		}
		rows, err := s.pool.Query(ctx, q, args...)
		if err != nil {
			yield(event{}, err)
			return
		}
		defer rows.Close()
		for rows.Next() {
			rec := event{Record: store.Record{Stream: stream, Shard: int(shard)}}
			var ver, seq int64
			if r.DataOnly {
				if err := rows.Scan(&ver, &seq, &rec.Data, &rec.Case, &rec.Epoch); err != nil {
					yield(event{}, err)
					return
				}
			} else {
				if err := rows.Scan(
					&ver, &seq, &rec.Data, &rec.Case, &rec.Epoch, &rec.RecordedAt,
					&rec.Metadata.Command, &rec.Metadata.RunID, &rec.Metadata.CausedBy,
					&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext, &rec.StoredAt,
				); err != nil {
					yield(event{}, err)
					return
				}
			}
			if err := s.known(rec.Epoch); err != nil {
				yield(event{}, err)
				return
			}
			rec.Version = uint64(ver)
			rec.Seq = uint64(seq)
			if !yield(rec, nil) {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(event{}, err)
		}
	}
}

// Event returns the stored event at key, unless its erasure is decided.
func (s *database) Event(ctx context.Context, key eventKey) (event, error) {
	return s.scanRecord(s.pool.QueryRow(ctx, eventByKeySQL+" AND NOT "+erasingEvent+" AND "+s.inEpoch(), key.shard, int64(key.seq)))
}

const eventByKeySQL = `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at), epoch
		FROM urdr_events e
		WHERE shard = $1 AND seq = $2`

// scanRecord decodes the event columns shared by point reads and log batches.
func (s *database) scanRecord(row pgx.Row) (event, error) {
	var rec event
	var ver, seq int64
	err := row.Scan(
		&rec.Shard, &seq, &rec.Stream.Type, &rec.Stream.ID, &ver,
		&rec.Case, &rec.Data, &rec.RecordedAt,
		&rec.Metadata.Command, &rec.Metadata.RunID, &rec.Metadata.CausedBy,
		&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext, &rec.StoredAt, &rec.Epoch,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return event{}, store.ErrUnknownPosition
	}
	if err != nil {
		return event{}, err
	}
	rec.Version = uint64(ver)
	rec.Seq = uint64(seq)
	if seq == 0 {
		// A grant has one empty row when it has no events.
		return rec, nil
	}
	return rec, s.known(rec.Epoch)
}

// Streams lists streams of f.Type in UTF-8 byte order (1 row per stream).
func (s *database) Streams(ctx context.Context, f store.StreamFilter) ([]*v.StreamSummary, error) {
	from, inclusive, to := f.Bounds()
	q := `SELECT stream_id, version, updated_at FROM urdr_streams WHERE stream_type = $1 AND ` + s.inEpoch()
	args := []any{f.Type}
	argN := 2
	if from != "" {
		op := ">"
		if inclusive {
			op = ">="
		}
		q += fmt.Sprintf(` AND stream_id COLLATE "C" %s $%d`, op, argN)
		args = append(args, from)
		argN++
	}
	if to != "" {
		q += fmt.Sprintf(` AND stream_id COLLATE "C" < $%d`, argN)
		args = append(args, to)
		argN++
	}
	q += ` ORDER BY stream_id COLLATE "C" ASC`
	if f.Limit > 0 {
		q += fmt.Sprintf(" LIMIT $%d", argN)
		args = append(args, f.Limit)
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*v.StreamSummary
	for rows.Next() {
		var id string
		var ver int64
		var updated time.Time
		if err := rows.Scan(&id, &ver, &updated); err != nil {
			return nil, err
		}
		out = append(out, v.StreamSummary_builder{
			StreamType: f.Type,
			StreamId:   id,
			Version:    uint64(ver),
			UpdatedAt:  timestamppb.New(updated),
		}.Build())
	}
	return out, rows.Err()
}

// LoadSnapshot returns a stream's snapshot for stateVersion at or before upTo.
func (s *database) LoadSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, upTo uint64) (store.Snapshot, bool, error) {
	shard := s.shard(stream)
	upToArg := int64(0)
	if upTo > 0 && upTo <= math.MaxInt64 {
		upToArg = int64(upTo)
	}
	var ver int64
	var data []byte
	err := s.pool.QueryRow(ctx, `
			SELECT version, data FROM urdr_snapshots
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3 AND state_version = $4
			  AND ($5::INT8 = 0 OR version <= $5) AND `+s.inEpoch(),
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

// ReadHistoryPage atomically reads a stream's head version (when through is 0)
// and up to limit events in (after, through] in a single lock-free MVCC snapshot.
func (s *database) ReadHistoryPage(ctx context.Context, stream store.StreamRef, after, through uint64, limit int) (uint64, []event, error) {
	if after > math.MaxInt64 || through > math.MaxInt64 {
		return 0, nil, errors.New("postgres: version out of range")
	}
	shard := s.shard(stream)
	q := `
		WITH head AS (
			SELECT LEAST(NULLIF($5::INT8,0), COALESCE((
				SELECT version FROM urdr_streams
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
			), 0)) AS v
		)
		SELECT 0::INT2 AS kind, head.v AS version, 0::INT8 AS seq, NULL::bytea AS data, ''::text AS event_case, ''::text AS epoch
		FROM head WHERE ` + s.inEpoch() + `
		UNION ALL
		SELECT 1::INT2 AS kind, h.version, h.seq, h.data, h.event_case, h.epoch
		FROM (
			SELECT version, seq, data, event_case, epoch
			FROM urdr_events
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
			  AND version > $4 AND version <= (SELECT v FROM head)
			ORDER BY version ASC
			LIMIT $6
		) h
		ORDER BY kind, version`
	rows, err := s.pool.Query(ctx, q, shard, stream.Type, stream.ID, int64(after), int64(through), limit)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	var resolved uint64
	var records []event
	for rows.Next() {
		var kind int16
		var evCase, epoch string
		var ver, seq int64
		var data []byte
		if err := rows.Scan(&kind, &ver, &seq, &data, &evCase, &epoch); err != nil {
			return 0, nil, err
		}
		if kind == 0 {
			resolved = uint64(ver)
			continue
		}
		if err := s.known(epoch); err != nil {
			return 0, nil, err
		}
		records = append(records, event{Seq: uint64(seq), Epoch: epoch, Record: store.Record{
			Stream:  stream,
			Shard:   int(shard),
			Version: uint64(ver),
			Data:    data,
			Case:    evCase,
		}})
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
SELECT set_config('urdr.claim', c.claimed, true), n.*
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
	}
	return `,
 CASE WHEN ` + refused + ` THEN ('` + appendRefused + `' || d.deleted::text || ')')::int END`
}

// appendChecks holds the check statements by whether the stream has events,
// whether it is the command's second, and the guard.
var appendChecks = func() (sql [2][2][2]string) {
	for also, gate := range []string{``, ` AND ` + appendGate} {
		for _, guard := range []appendGuard{unguarded, guardsWrites} {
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
   command, run_id, caused_by, correlation_id, actor, trace_parent, epoch)
 SELECT s.shard, s.seq - $5 + ev.ord, $2, $3, $4 + ev.ord, ev.event_case, ev.data, $15::timestamptz,
        $9, $10, $11, $12, $13, $14, ` + currentEpoch + `
 FROM s CROSS JOIN UNNEST($6::INT8[], $7::TEXT[], $8::BYTEA[]) AS ev(ord, event_case, data)
)`

// appendSeqSQL and appendKeepSeqSQL end appendEventsSQL with the last sequence
// it assigned; the second also keeps it, in a setting local to the
// transaction, for the statement of the command's other stream.
const (
	appendSeqSQL     = ` SELECT seq, now() FROM s`
	appendKeepSeqSQL = ` SELECT seq, now(), set_config('urdr.seq', seq::text, true) FROM s`
)

// otherSeq is the sequence that appendKeepSeqSQL kept, or 0 for a command
// with events on one stream only.
const otherSeq = `COALESCE(NULLIF(current_setting('urdr.seq', true), ''), '0')::int8`

// replaceOutcome completes the row that outcomeClaimSQL reserved.
const replaceOutcome = ` ON CONFLICT (key) DO UPDATE SET stream_type = EXCLUDED.stream_type, stream_id = EXCLUDED.stream_id, second_type = EXCLUDED.second_type, second_id = EXCLUDED.second_id, version = EXCLUDED.version, second_ver = EXCLUDED.second_ver, events = EXCLUDED.events, second_events = EXCLUDED.second_events, last_seq = EXCLUDED.last_seq, second_seq = EXCLUDED.second_seq, command = EXCLUDED.command, epoch = EXCLUDED.epoch, rejection = EXCLUDED.rejection, token_expires = EXCLUDED.token_expires, recorded_at = EXCLUDED.recorded_at, request_hash = EXCLUDED.request_hash, expires_at = EXCLUDED.expires_at, event_shard = EXCLUDED.event_shard, event_seq = EXCLUDED.event_seq, processing_id = EXCLUDED.processing_id`

// appendOutcomeSQL completes appendEventsSQL with the command's outcome and
// the last sequence of each stream. $34 is whether s is of the second stream.
const appendOutcomeSQL = `, cmd AS (
 INSERT INTO urdr_commands (key, stream_type, stream_id, second_type, second_id,
  version, second_ver, events, second_events, command, epoch, rejection, request_hash, token_expires, expires_at, event_shard, event_seq, processing_id, last_seq, second_seq, recorded_at)
 SELECT $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30::timestamptz, $31::int2, $32::int8, $33::text,
  CASE WHEN $34::bool THEN ` + otherSeq + ` ELSE s.seq END, CASE WHEN $34 THEN s.seq ELSE ` + otherSeq + ` END, now() FROM s
` + replaceOutcome + `
)`

// AppendBatch appends to one stream or two. The key claim, the streams'
// validation, the sequences, the events, the unique claims and the
// outcome travel as one batch that is its own transaction, one round trip.
// Every statement is sent before the first answer arrives,
// so a refused claim or a stale version is reported from its own result, and
// the transaction rolls back whatever the later statements did or failed to
// do. Stream rows are written in the order of the streams' types and ids and
// sequences assigned in the order of the shards, so that commands on the
// same streams or shards wait for each other in one order.
func (s *database) AppendBatch(ctx context.Context, a appendRequest) ([]event, error) {
	keyed := a.Outcome != nil && a.Outcome.Key != ""
	reads := len(a.Reads) > 0 // Whether it depends on a stream that it does not write.
	shards := make([]int16, len(a.Writes))
	checks := make([]int, len(a.Writes))
	var writes []int
	for i, w := range a.Writes {
		shards[i], checks[i] = s.shard(w.Stream), i
		if len(w.Events) > 0 {
			writes = append(writes, i)
		} else {
			reads = true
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
	perWrite := make([][]event, len(a.Writes))
	at := s.recordedNow()
	// records is the records of a write whose first event has the sequence
	// first, or none yet when first is 0.
	records := func(i int, first uint64, storedAt time.Time) []event {
		w := a.Writes[i]
		recs := make([]event, len(w.Events))
		for j, ev := range w.Events {
			recs[j].Record = store.Record{Stream: w.Stream, Version: w.Expected + uint64(j) + 1,
				Shard: int(shards[i]), RecordedAt: at, StoredAt: storedAt,
				Data: ev.Data, Case: ev.Case, TraceContext: a.TraceContext, Metadata: a.Metadata, Decoded: ev.Decoded}
			if first > 0 {
				recs[j].Seq = first + uint64(j)
			}
		}
		return recs
	}
	queue := func(guard appendGuard) func(*pgx.Batch) {
		return func(batch *pgx.Batch) {
			if keyed {
				o := a.Outcome
				var second store.StreamRef
				if len(o.Streams) == 2 {
					second = o.Streams[1].Stream
				}
				batch.Queue(appendClaimSQL, o.Key, timeOrNull(o.DecideBefore), a.Prepared, o.Command, bytesOrEmpty(o.RequestHash), second.Type, second.ID)
			}
			if a.Emission != 0 {
				batch.Queue(checkEmission, shardsOf(shards), int64(a.Emission), keyed)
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
			for _, r := range a.Reads {
				batch.Queue(checkReadSQL, r.GetList(), r.GetIndex(), r.GetValue(), cellatomic.MaxRowPage+1, r.GetDigest(), keyed)
			}
			if reads {
				batch.Queue(checkDeletions, shards[0], keyed)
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
					a.Metadata.Command, a.Metadata.RunID, a.Metadata.CausedBy, a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext, at}
				switch last := n == len(writes)-1; {
				case last && keyed:
					query += appendOutcomeSQL + appendSeqSQL
					args = append(append(args, outcomeArgs(*a.Outcome)...), i == 1)
				case last:
					query += appendSeqSQL
				default:
					query += appendKeepSeqSQL
				}
				batch.Queue(query, args...)
			}
			if keyed && len(writes) == 0 {
				queueOutcome(batch, *a.Outcome)
			}
			if a.proof != nil {
				batch.Queue("INSERT INTO urdr_decision_proofs (key, proof) SELECT $1,$2 WHERE "+appendGate, a.proofKey, a.proof)
			}
			queueUniques(batch, a.Uniques)
			queueRows(batch, a.Rows)
			for _, o := range a.Outdated {
				batch.Queue(markRowSQL, o.List, a.Writes[o.Stream].Stream.ID)
			}
			for _, w := range a.Snapshots {
				batch.Queue(appendSnapshotSQL, s.shard(w.Stream), w.Stream.Type, w.Stream.ID, w.StateVersion, int64(w.Snapshot.Version), w.Snapshot.Data)
			}
		}
	}
	// read reads the results of the statements queue queued with guard, of
	// which the batch has more results after.
	read := func(guard appendGuard) func(br pgx.BatchResults, more int) error {
		return func(br pgx.BatchResults, more int) error {
			clear(perWrite)
			if keyed {
				more--
				if err := readAppendClaim(br); err != nil {
					return err
				}
			}
			if a.Emission != 0 {
				more--
				if err := readEmissionCheck(br); err != nil {
					return err
				}
			}
			for n := range checks {
				more--
				if err := readAppendCheck(br.QueryRow(), guard != unguarded && n == len(checks)-1); err != nil {
					return err
				}
			}
			for range a.Reads {
				more--
				if err := readReadCheck(br); err != nil {
					return err
				}
			}
			if reads {
				more--
				if err := readDeletionCheck(br); err != nil {
					return err
				}
			}
			for n, i := range writes {
				more--
				w := a.Writes[i]
				var endSeq int64
				var storedAt time.Time
				dest := []any{&endSeq, &storedAt}
				if n < len(writes)-1 {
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
	err := retryTx(ctx, func() error {
		return s.inTurn(ctx, moved, func() error {
			return s.batchTx(ctx, queue(guardsWrites), read(guardsWrites))
		})
	})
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
		return errors.Join(errDuplicateCommand, pgx.ErrNoRows)
	}
	if rows.RawValues()[0] == nil {
		taken, err := scanOutcome(afterClaim{rows})
		rows.Close()
		if err != nil {
			return errors.Join(errDuplicateCommand, err)
		}
		return &duplicateCommandError{Outcome: taken}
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
				return errDeleted
			}
			return errVersionConflict
		}
		return err
	}
	if deleted {
		return errDeleted
	}
	if !expected {
		return errVersionConflict
	}
	return nil
}

const appendGate = `current_setting('urdr.append', true) = 'true'`

// recordedNow is the time an append records its events at.
func (s *database) recordedNow() time.Time {
	return s.now().UTC().Truncate(time.Microsecond)
}

// lockOutWriters lets the running transactions that write what a deletion reads
// end and keeps out the next ones. Locking rows instead would not do: a worker
// that changes a lane while the deletion waits for it fails the deletion once
// more, and a new step on an index page that the deletion read conflicts with
// it even if the step is of another stream. The mode also keeps out workers that
// have only locked their lane, which would otherwise deadlock with the deletion.
// Reads go on.
//
// Every transaction that writes several of these tables takes them in this
// order: a worker its lane before its state, and a deletion both before the
// stream.
const lockOutWriters = `LOCK TABLE urdr_grants, urdr_cell_state, urdr_waits, urdr_streams IN EXCLUSIVE MODE`

// deleteStream can conflict with every change of a lane or of handler state and
// with events on the same index page, so a shard that is never idle could fail
// each attempt.
//
// Two deletions at once cannot both commit, because each changes the rows of
// markDeletion. Those of one process take turns instead of failing each other
// and then locking everybody out.
//
// check decides in the same transaction whether the stream may go.
func (s *database) deleteStream(ctx context.Context, stream store.StreamRef, c *cell, check func(pgx.Tx) error) error {
	select {
	case s.deletionTurn <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.deletionTurn }()
	shard := s.shard(stream)
	return s.runTxLocking(ctx, lockOutWriters, func(tx pgx.Tx) error {
		if err := check(tx); err != nil {
			return err
		}
		if err := c.deleteSteps(ctx, tx, stream, shard); err != nil {
			return err
		}
		var batch pgx.Batch
		// A command that writes to the stream has the row before the snapshot. In
		// another order the two could deadlock.
		batch.Queue(`SELECT FROM urdr_streams WHERE stream_type = $1 AND stream_id = $2 FOR UPDATE`, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_events WHERE shard = $1 AND stream_type = $2 AND stream_id = $3`,
			shard, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_snapshots WHERE shard = $1 AND stream_type = $2 AND stream_id = $3`,
			shard, stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_streams WHERE stream_type = $1 AND stream_id = $2`,
			stream.Type, stream.ID)
		batch.Queue(`DELETE FROM urdr_rows WHERE stream_type = $1 AND stream_id = $2`, stream.Type, stream.ID)
		// An empty namespace invalidates every generation of this permanent deletion.
		batch.Queue(`INSERT INTO urdr_unique_generation
            SELECT $1::text,$2::text,'',1,true
            WHERE EXISTS (SELECT 1 FROM urdr_unique WHERE stream_type=$1 AND stream_id=$2)
            ON CONFLICT DO NOTHING`,
			stream.Type, stream.ID)
		batch.Queue(`
			INSERT INTO urdr_deleted (shard, stream_type, stream_id, deleted_at)
			VALUES ($1, $2, $3, now()) ON CONFLICT (shard, stream_type, stream_id) DO UPDATE SET deleted_at = EXCLUDED.deleted_at, state = EXCLUDED.state`,
			shard, stream.Type, stream.ID)
		br := tx.SendBatch(ctx, &batch)
		for range batch.Len() {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return err
			}
		}
		if err := br.Close(); err != nil {
			return err
		}
		return s.markDeletion(ctx, tx)
	})
}

// Outcome returns the recorded outcome for key, also when it has expired.
func (s *database) Outcome(ctx context.Context, key string) (outcome, bool, error) {
	o, err := scanOutcome(s.pool.QueryRow(ctx, outcomeSQL+" AND "+s.inEpoch(), key))
	if errors.Is(err, pgx.ErrNoRows) {
		return outcome{}, false, nil
	}
	return o, err == nil, err
}

const outcomeSQL = `SELECT ` + outcomeColumns + ` FROM urdr_commands WHERE key = $1`

const outcomeColumns = `key, stream_type, stream_id, second_type, second_id,
 version, second_ver, events, second_events, last_seq, second_seq, command, epoch, rejection, expires_at, request_hash, token_expires`

// scanOutcome reads a row of outcomeColumns.
func scanOutcome(row pgx.Row) (o outcome, err error) {
	var a, b streamVersion
	var expires *time.Time
	if err := row.Scan(&o.Key, &a.Stream.Type, &a.Stream.ID, &b.Stream.Type, &b.Stream.ID,
		&a.Version, &b.Version, &a.Events, &b.Events, &a.Seq, &b.Seq, &o.Command, &o.Epoch, &o.Rejection, &expires, &o.RequestHash, &o.TokenExpires); err != nil {
		return outcome{}, err
	}
	if expires != nil {
		o.Expires = *expires
	}
	for _, s := range []streamVersion{a, b} {
		if s.Stream.Type != "" {
			o.Streams = append(o.Streams, s)
		}
	}
	return o, nil
}

// LookupUnique resolves a claimed value in namespace to its owning stream, if
// any, with the version of the emission contract at the time.
func (s *database) LookupUnique(ctx context.Context, namespace, value string) (store.StreamRef, uint64, error) {
	var typ, id *string
	var version int64
	err := s.pool.QueryRow(ctx, `SELECT e.version, u.stream_type, u.stream_id FROM urdr_emission e
 LEFT JOIN urdr_unique u ON u.namespace = $1 AND u.value = $2 AND NOT `+staleClaim+` WHERE e.shard = 0 AND `+s.inEpoch(),
		namespace, value,
	).Scan(&version, &typ, &id)
	if err != nil || typ == nil {
		return store.StreamRef{}, uint64(version), err
	}
	return store.StreamRef{Type: *typ, ID: *id}, uint64(version), nil
}

// outcomeClaimSQL reserves a key inside the outcome's transaction. An insert
// avoids the broad predicate locks of reading an absent key before writing it.
// The complete outcome replaces this reservation before commit.
//
// It reserves nothing once $2, the time before which the command must be
// decided, has passed. An outcome that is kept until $2 is never replaced,
// because the command may have waited for the row past that time.
// A prepared request also keeps its own result while it is present. The
// key identifies the first stream and the command ID. Compare the rest of
// the request while holding the row, even for speculative execution. Nor does it
// replace the outcome of an effect, whose event can still wait (purgeEffects).
//
// It reads the clock again when the row is in the index, and fails after $2.
// Whoever finds no such row from then on, and none that is being written, knows
// that no attempt commits (settled).
const outcomeClaimSQL = `INSERT INTO urdr_commands (key) SELECT $1
 WHERE $2::timestamptz IS NULL OR $2 > clock_timestamp()
 ON CONFLICT (key) DO UPDATE SET recorded_at = EXCLUDED.recorded_at
 WHERE urdr_commands.expires_at <= clock_timestamp() AND urdr_commands.processing_id IS NULL
  AND ($2::timestamptz IS NULL OR urdr_commands.expires_at < $2)
  AND (NOT $3::bool OR (urdr_commands.command, urdr_commands.request_hash, urdr_commands.second_type, urdr_commands.second_id)
    IS DISTINCT FROM ($4::text, $5::bytea, $6::text, $7::text))
 RETURNING CASE WHEN $2::timestamptz IS NULL OR $2 > clock_timestamp() THEN 'true' ELSE ('` + claimedLate + `' || key)::bool::text END AS claimed`

// claimedLate begins what a claim fails with that came too late.
const claimedLate = `urdr: the time to decide a command is over: `

// settled returns the outcome under the key of a prepared request whose time
// ended at before, or proves that no attempt commits one from now on.
//
// It claims the key as an attempt does, which waits for the end of an attempt
// that has claimed it and fails without the right to write or on a standby, and
// takes the claim back. A later attempt reads the clock after its claim, so it
// is too late. The transaction is READ COMMITTED so that its last statement
// sees what the claim waited for.
func (s *database) settled(ctx context.Context, key string, before time.Time) (o outcome, found bool, err error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{BeginQuery: "BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE; " + lockChange + "; SELECT " + s.fenceSQL()})
	if err != nil {
		return o, false, fenced(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	var over bool
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp() >= $1, set_config('lock_timeout', $2, true)`,
		before.Add(cellatomic.ClockSkew), settleTimeout).Scan(&over, new(string)); err != nil {
		return o, false, err
	}
	if !over {
		return o, false, cellatomic.Unsettled()
	}
	claim, err := tx.Exec(ctx, `INSERT INTO urdr_commands (key) VALUES ($1) ON CONFLICT (key) DO NOTHING`, key)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "55P03" {
		return o, false, cellatomic.Unsettled()
	}
	if err != nil || claim.RowsAffected() == 1 {
		return o, false, err
	}
	o, err = scanOutcome(tx.QueryRow(ctx, outcomeSQL+" AND "+s.inEpoch(), key))
	if errors.Is(err, pgx.ErrNoRows) {
		return o, false, nil
	}
	return o, err == nil, err
}

// settleTimeout is how long settled waits for another attempt.
const settleTimeout = "1s"

func timeOrNull(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// outcomeArgs returns o's columns without its sequences and time: key, the two
// streams, their versions and numbers of events, command, epoch, rejection,
// request hash, the two ends and the source of an effect.
func outcomeArgs(o outcome) []any {
	var s [2]streamVersion
	copy(s[:], o.Streams)
	var shard *int16
	var seq *int64
	var handler *string
	if e := o.Source; e != nil {
		shard, seq, handler = &e.Event.shard, new(int64(e.Event.seq)), &e.ProcessingID
	}
	return []any{o.Key, s[0].Stream.Type, s[0].Stream.ID, s[1].Stream.Type, s[1].Stream.ID, int64(s[0].Version), int64(s[1].Version),
		int16(s[0].Events), int16(s[1].Events), o.Command, o.Epoch, o.Rejection, bytesOrEmpty(o.RequestHash), o.TokenExpires, timeOrNull(o.Expires), shard, seq, handler}
}

// insertOutcomeSQL begins a statement with the columns of outcomeArgs and the time.
const insertOutcomeSQL = `INSERT INTO urdr_commands (` + commandColumns + `, recorded_at)`

const commandColumns = `key, stream_type, stream_id, second_type, second_id,
 version, second_ver, events, second_events, command, epoch, rejection, request_hash, token_expires, expires_at, event_shard, event_seq, processing_id`

// queueOutcome queues the record of the outcome o of a command without
// events at the transaction's time. It records nothing for a refused
// command.
func queueOutcome(batch *pgx.Batch, o outcome) {
	batch.Queue(insertOutcomeSQL+`
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15::timestamptz, $16::int2, $17::int8, $18::text, now() WHERE `+appendGate+replaceOutcome,
		outcomeArgs(o)...,
	)
}

func bytesOrEmpty(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
