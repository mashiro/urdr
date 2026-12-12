package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// ShardHeads returns the current sequence number of every shard.
func (s *Store) ShardHeads(ctx context.Context) ([]uint64, error) {
	rows, err := s.pool.Query(ctx, `SELECT shard, seq FROM urdr_shards ORDER BY shard`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	heads := make([]uint64, s.shards)
	for rows.Next() {
		var sh int16
		var seq int64
		if err := rows.Scan(&sh, &seq); err != nil {
			return nil, err
		}
		if int(sh) >= 0 && int(sh) < len(heads) {
			heads[sh] = uint64(seq)
		}
	}
	return heads, rows.Err()
}

// ReadShardAfter reads up to limit events on shard with seq > afterSeq.
func (s *Store) ReadShardAfter(ctx context.Context, shard int16, afterSeq uint64, limit int) ([]store.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
		FROM urdr_events
		WHERE shard = $1 AND seq > $2
		ORDER BY seq ASC
		LIMIT $3`,
		shard, int64(afterSeq), limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRecords(rows)
}

func scanRecords(rows pgx.Rows) ([]store.Record, error) {
	var out []store.Record
	for rows.Next() {
		var rec store.Record
		var ver, seq int64
		var causedBy string
		if err := rows.Scan(
			&rec.Shard, &seq, &rec.Stream.Type, &rec.Stream.ID, &ver,
			&rec.Case, &rec.Data, &rec.RecordedAt,
			&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy,
			&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext, &rec.StoredAt,
		); err != nil {
			return nil, err
		}
		cb, err := store.ParseEventKey(causedBy)
		if err != nil {
			return nil, err
		}
		rec.Version = uint64(ver)
		rec.Seq = uint64(seq)
		rec.Metadata.CausedBy = cb
		out = append(out, rec)
	}
	return out, rows.Err()
}

// ReadAfter reads up to limit events across shards (all shards when empty)
// after cursor, preserving sequence order within each shard.
func (s *Store) ReadAfter(ctx context.Context, cursor store.Cursor, shards []int16, limit int) ([]store.Record, store.Cursor, error) {
	heads, err := s.ShardHeads(ctx)
	if err != nil {
		return nil, nil, err
	}
	// Validate cursor watermarks do not exceed shard heads.
	for sh, seq := range cursor {
		if int(sh) < 0 || int(sh) >= len(heads) || seq > heads[sh] {
			return nil, nil, store.ErrUnknownPosition
		}
	}
	if limit <= 0 {
		return nil, cursor.Clone(), nil
	}
	var target []int16
	if len(shards) == 0 {
		for sh := range int16(s.shards) {
			if heads[sh] > cursor[sh] {
				target = append(target, sh)
			}
		}
	} else {
		for _, sh := range shards {
			if int(sh) >= 0 && int(sh) < len(heads) && heads[sh] > cursor[sh] {
				target = append(target, sh)
			}
		}
	}
	next := cursor.Clone()
	if len(target) == 0 {
		return nil, next, nil
	}
	// Fetch from all behind shards in 1 pipelined pgx.Batch.
	var batch pgx.Batch
	for _, sh := range target {
		batch.Queue(`
			SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
			       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
			FROM urdr_events
			WHERE shard = $1 AND seq > $2
			ORDER BY seq ASC
			LIMIT $3`,
			sh, int64(cursor[sh]), limit,
		)
	}
	br := s.pool.SendBatch(ctx, &batch)
	var queues [][]store.Record
	for range target {
		rows, err := br.Query()
		if err != nil {
			_ = br.Close()
			return nil, nil, err
		}
		recs, err := scanRecords(rows)
		rows.Close()
		if err != nil {
			_ = br.Close()
			return nil, nil, err
		}
		queues = append(queues, recs)
	}
	if err := br.Close(); err != nil {
		return nil, nil, err
	}
	// Merge shard heads, never sorting a shard by wall time: concurrent
	// appends can record timestamps in the opposite order to their sequences.
	// Advancing past a lower, unreturned sequence would permanently skip it.
	all := make([]store.Record, 0, limit)
	for len(all) < limit {
		best := -1
		for i, q := range queues {
			if len(q) == 0 {
				continue
			}
			if best < 0 || q[0].StoredAt.Before(queues[best][0].StoredAt) ||
				(q[0].StoredAt.Equal(queues[best][0].StoredAt) && q[0].Shard < queues[best][0].Shard) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		r := queues[best][0]
		queues[best] = queues[best][1:]
		all = append(all, r)
		next[r.Shard] = r.Seq
	}

	return all, next, nil
}

// ReadLatest reads the latest limit events across all shards in chronological
// order together with the current shard heads as cursor.
func (s *Store) ReadLatest(ctx context.Context, limit int) ([]store.Record, store.Cursor, error) {
	heads, err := s.ShardHeads(ctx)
	if err != nil {
		return nil, nil, err
	}
	cursor := store.Cursor{}
	for sh, seq := range heads {
		if seq > 0 {
			cursor[int16(sh)] = seq
		}
	}
	if limit <= 0 {
		return nil, cursor, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
		FROM urdr_events
		ORDER BY recorded_at DESC, shard DESC, seq DESC
		LIMIT $1`, limit,
	)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	recs, err := scanRecords(rows)
	if err != nil {
		return nil, nil, err
	}
	// The events were read after the heads: those appended in between come
	// after the cursor, and are left to the read that continues from it.
	recs = slices.DeleteFunc(recs, func(r store.Record) bool { return r.Seq > cursor[r.Shard] })
	slices.Reverse(recs)
	return recs, cursor, nil
}

// BehindShards returns the subset of shards (all shards when empty) where
// urdr_shards.seq > COALESCE(urdr_followers.seq, 0) for name.
func (s *Store) BehindShards(ctx context.Context, name string, shards []int16) ([]int16, error) {
	var rows pgx.Rows
	var err error
	if len(shards) == 0 {
		rows, err = s.pool.Query(ctx, `
			SELECT s.shard
			FROM urdr_shards s
			LEFT JOIN urdr_followers f ON f.name = $1 AND f.shard = s.shard
			WHERE s.seq > COALESCE(f.seq, 0)
			ORDER BY s.shard`, name)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT s.shard
			FROM urdr_shards s
			LEFT JOIN urdr_followers f ON f.name = $1 AND f.shard = s.shard
			WHERE s.shard = ANY($2) AND s.seq > COALESCE(f.seq, 0)
			ORDER BY s.shard`, name, shards)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int16
	for rows.Next() {
		var sh int16
		if err := rows.Scan(&sh); err != nil {
			return nil, err
		}
		out = append(out, sh)
	}
	return out, rows.Err()
}

// errEmptyProjection rolls back checkpoint claims when no work was available.
var errEmptyProjection = errors.New("postgres: empty projection batch")

// projectionEventsSQL claims only the requested checkpoint through its primary
// key. A plain read can acquire a table-wide predicate lock on this small table.
// The claim and bounded event read share the transaction applying the view.
const projectionEventsSQL = `
 WITH position AS (
  INSERT INTO urdr_followers (name, shard, seq) VALUES ($2, $1, 0)
  ON CONFLICT (name, shard) DO UPDATE SET seq=urdr_followers.seq
  RETURNING seq
 )
 SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
        command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
 FROM urdr_events
 WHERE shard=$1 AND seq>(SELECT seq FROM position)
 ORDER BY seq LIMIT $3`

// AdvanceShard reads up to limit events on shard after projection's recorded
// seq, calls apply, and updates urdr_followers.seq in one SERIALIZABLE tx.
func (s *Store) AdvanceShard(ctx context.Context, projection string, shard int16, limit int, versioned bool, apply store.AdvanceFunc) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	if shard < 0 || int(shard) >= s.shards {
		return 0, store.ErrUnknownPosition
	}
	var applied int
	var clearedStopped bool
	var round *tracing.Round
	var started time.Time
	var version *store.ProjectionVersion
	var records []store.Record
	err := runApplied(func(sent bool) error {
		return s.runObservedBegunTx(ctx, func(batch *pgx.Batch) {
			started = time.Now()
			applied = 0
			clearedStopped = false
			if versioned {
				batch.Queue(`SELECT version, digest FROM urdr_projection_versions WHERE name = $1`, projection)
			}
			batch.Queue(projectionEventsSQL, shard, projection, limit)
		}, func(br pgx.BatchResults, _ int) error {
			version = nil
			if versioned {
				v := new(store.ProjectionVersion)
				err := br.QueryRow().Scan(&v.Version, &v.Digest)
				if err == nil {
					version = v
				} else if !errors.Is(err, pgx.ErrNoRows) {
					return err
				}
			}
			rows, err := br.Query()
			if err != nil {
				return err
			}
			records, err = scanRecords(rows)
			rows.Close()
			if err != nil {
				return err
			}
			if len(records) == 0 {
				return errEmptyProjection
			}
			return nil
		}, func(tx pgx.Tx) error {
			rctx, r := tracing.Advance(ctx, &s.tracer, tracing.KindProjection, projection, started)
			round = &r
			round.Read(records, false)

			lastSeq := int64(records[len(records)-1].Seq)
			// The events were read and the checkpoint advances in the same
			// SERIALIZABLE transaction. The cleanup depends on the checkpoint
			// CTE, so both are one statement.
			err := commitApplied(rctx, tx, sent, func(tx store.Tx) error { return apply(rctx, tx, records, version) }, func(batch *pgx.Batch) {
				batch.Queue(`
			WITH advanced AS (
				INSERT INTO urdr_followers (name, shard, seq, updated_at)
				VALUES ($1, $2, $3, now()) ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, updated_at = EXCLUDED.updated_at RETURNING seq
			)
			DELETE FROM urdr_failures
			WHERE name = $1 AND shard = $2 AND (seq = 0 OR seq <= $3)
			  AND EXISTS (SELECT 1 FROM advanced)
			RETURNING stopped`,
					projection, shard, lastSeq)
			}, func(br pgx.BatchResults) error {
				var wasStopped bool
				err := br.QueryRow().Scan(&wasStopped)
				if errors.Is(err, pgx.ErrNoRows) {
					return nil
				}
				clearedStopped = err == nil && wasStopped
				return err
			})
			if err != nil {
				return err
			}
			applied = len(records)
			return nil
		}, func(err error, attempt int, elapsed time.Duration) {
			if round != nil {
				round.Transaction(attempt, elapsed)
				round.End(err)
				round = nil
			}
		})
	})
	if errors.Is(err, errEmptyProjection) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if applied > 0 {
		if clearedStopped {
			s.announce(coord.NoticeAdvanced, coord.NoticeResumed)
		} else {
			s.announce(coord.NoticeAdvanced)
		}
	}
	return applied, nil
}

// PassShard moves the reactor's position on the shard from from to to.
func (s *Store) PassShard(ctx context.Context, reactor string, shard int16, from, to uint64) (bool, error) {
	var passed bool
	if err := s.pool.QueryRow(ctx, passShardSQL, reactor, shard, to, from).Scan(&passed); err != nil {
		return false, err
	}
	if passed {
		s.announce(coord.NoticeAdvanced)
	}
	return passed, nil
}

// passShardSQL moves a reactor's position on a shard ($1, $2) to $3 when it
// is at $4 and the reactor is not paused, through the primary key, and
// tells whether it did. It reads no event. With the position it removes the
// failures recorded up to it, as the progress of a round does. It is sent
// alone, at the pool's isolation level and not SERIALIZABLE: it changes one
// row it finds by its key and the position expected, so that a round's
// progress on the same position, or another such statement, and it do not
// both move the position; a pause that commits while it runs is as one
// after it.
const passShardSQL = `
	WITH moved AS (
		UPDATE urdr_followers SET seq = $3, updated_at = now()
		WHERE name = $1 AND shard = $2 AND seq = $4
			AND NOT EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1)
		RETURNING seq
	), forgotten AS (
		DELETE FROM urdr_failures
		WHERE name = $1 AND shard = $2 AND (seq = 0 OR seq <= $3) AND EXISTS (SELECT 1 FROM moved)
	)
	SELECT EXISTS (SELECT 1 FROM moved)`

// reactorProgressSQL moves a reactor's position on a shard ($1, $2) to $3
// when it is at $4, through the primary key and without a read: a read of a
// small table can take a predicate lock on all of it, and the rounds of
// other shards would then conflict. At another position the statement
// fails, so that the statements and the COMMIT that travel with it are
// skipped. The cast reads the row the statement wrote, so it is evaluated
// for such a position only and never while planning.
const reactorProgressSQL = `
	WITH won AS (
		INSERT INTO urdr_followers (name, shard, seq, updated_at) VALUES ($1, $2, $3, now())
		ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, updated_at = EXCLUDED.updated_at
		WHERE urdr_followers.seq = $4
		RETURNING (xmax = 0) AS inserted
	), w AS (
		SELECT COALESCE((SELECT NOT inserted OR $4 = 0 FROM won), false) AS recorded
	)
	SELECT recorded FROM w
	WHERE recorded OR ('` + positionMoved + ` (' || recorded::text || ')')::int = 0`

// reactorProgressAloneSQL is reactorProgressSQL for a reaction that writes
// nothing with its progress, which is most: it forgets the shard's failures
// up to the position and tells whether the reactor is paused as well, the
// two statements that otherwise follow the progress and a reaction's
// writes.
const reactorProgressAloneSQL = `
	WITH won AS (
		INSERT INTO urdr_followers (name, shard, seq, updated_at) VALUES ($1, $2, $3, now())
		ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, updated_at = EXCLUDED.updated_at
		WHERE urdr_followers.seq = $4
		RETURNING (xmax = 0) AS inserted
	), w AS (
		SELECT COALESCE((SELECT NOT inserted OR $4 = 0 FROM won), false) AS recorded
	), forgotten AS (
		DELETE FROM urdr_failures
		WHERE name = $1 AND shard = $2 AND (seq = 0 OR seq <= $3) AND (SELECT recorded FROM w)
	)
	SELECT recorded, EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1) FROM w
	WHERE recorded OR ('` + positionMoved + ` (' || recorded::text || ')')::int = 0`

// positionMoved begins the message of the error reactorProgressSQL fails with.
const positionMoved = `urdr: another process recorded the progress of the reactor`

// isPositionMoved reports whether err is the failure of reactorProgressSQL.
func isPositionMoved(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22P02" && strings.Contains(pgErr.Message, positionMoved)
}

// queuedWrites are the statements a reaction records with its progress, kept
// until the round sends them.
type queuedWrites []queuedWrite

type queuedWrite struct {
	sql  string
	args []any
}

// Exec keeps the statement; its failure is the round's.
func (q *queuedWrites) Exec(_ context.Context, sql string, args ...any) error {
	*q = append(*q, queuedWrite{sql: sql, args: args})
	return nil
}

// ReactShard reads up to limit events on shard after reactor's recorded seq,
// runs react outside a write tx, and commits write + CAS urdr_followers.seq.
func (s *Store) ReactShard(ctx context.Context, reactor string, shard int16, limit int, react store.ReactFunc) (read, done int, paused bool, err error) {
	if limit <= 0 {
		return 0, 0, false, nil
	}
	started := time.Now()
	// The position and the events after it travel together. The two
	// statements may see different positions when another process records
	// progress in between; the position check of the progress transaction
	// then finds the position moved, and the round records nothing. The
	// position is not told from the events: sequences of a deleted stream are
	// missing before them.
	var batch pgx.Batch
	batch.Queue(`
		SELECT
			EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1),
			COALESCE((SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2), 0)`,
		reactor, shard)
	batch.Queue(`
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
		FROM urdr_events
		WHERE shard = $2 AND seq > COALESCE((SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2), 0)
		  AND NOT EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1)
		ORDER BY seq ASC
		LIMIT $3`,
		reactor, shard, limit)
	// The steps recorded for those events: none, unless a reaction to one
	// of them failed or another process is reacting to it.
	batch.Queue(`
		SELECT seq, step_name, result_type, data
		FROM urdr_steps
		WHERE reactor = $1 AND shard = $2
		  AND seq > COALESCE((SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2), 0)
		ORDER BY seq ASC, step_name ASC`,
		reactor, shard)
	var isPaused bool
	var curSeq int64
	var recs []store.Record
	var steps []store.Step
	br := s.pool.SendBatch(ctx, &batch)
	if err := br.QueryRow().Scan(&isPaused, &curSeq); err != nil {
		_ = br.Close()
		return 0, 0, false, err
	}
	rows, err := br.Query()
	if err == nil {
		recs, err = scanRecords(rows)
		rows.Close()
	}
	if err == nil {
		if rows, err = br.Query(); err == nil {
			for rows.Next() {
				st := store.Step{Reactor: reactor, Key: store.EventKey{Shard: shard}}
				var seq int64
				if err = rows.Scan(&seq, &st.Name, &st.Type, &st.Data); err != nil {
					break
				}
				st.Key.Seq = uint64(seq)
				steps = append(steps, st)
			}
			if err == nil {
				err = rows.Err()
			}
			rows.Close()
		}
	}
	if cerr := br.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, 0, false, err
	}
	if isPaused {
		return 0, 0, true, nil
	}
	if len(recs) == 0 {
		return 0, 0, false, nil
	}
	done, paused, err = s.reactRecords(ctx, started, reactor, shard, curSeq, recs, steps, react)
	return len(recs), done, paused, err
}

// ReactRecords reacts to events the caller has, with no read.
func (s *Store) ReactRecords(ctx context.Context, reactor string, shard int16, from uint64, records []store.Record, react store.ReactFunc) (done int, paused bool, err error) {
	if len(records) == 0 {
		return 0, false, nil
	}
	return s.reactRecords(ctx, time.Now(), reactor, shard, int64(from), records, nil, react)
}

// reactRecords runs react for the events recs of the shard, which follow
// the position curSeq, with the steps recorded for them, and records the
// progress of those done: nothing when the reactor's position is not the
// one the events follow.
func (s *Store) reactRecords(ctx context.Context, started time.Time, reactor string, shard int16, curSeq int64, recs []store.Record, steps []store.Step,
	react store.ReactFunc) (done int, paused bool, err error) {
	ctx, round := tracing.Advance(ctx, &s.tracer, tracing.KindReactor, reactor, started)
	round.Read(recs, false)
	defer func() { round.End(err) }()
	expectedSeq := curSeq
	remaining := recs

	for len(remaining) > 0 {
		// The steps of the events still to react to.
		for len(steps) > 0 && steps[0].Key.Seq < remaining[0].Seq {
			steps = steps[1:]
		}
		n, write, rerr := react(ctx, remaining, steps)
		if n > len(remaining) {
			n = len(remaining)
		}
		if n > 0 {
			lastSeq := int64(remaining[n-1].Seq)
			recCtx := ctx
			var cancel context.CancelFunc
			if ctx.Err() != nil {
				recCtx, cancel = context.WithTimeout(context.Background(), store.RecordTimeout)
			}
			var moved, pausedNow bool
			werr := retakingKeys(recCtx, func(recCtx context.Context) error {
				var writes queuedWrites
				if write != nil {
					if err := write(recCtx, &writes); err != nil {
						return err
					}
				}
				alone := len(writes) == 0
				err := s.runBatchTx(recCtx, func(batch *pgx.Batch) {
					if alone {
						batch.Queue(reactorProgressAloneSQL, reactor, shard, lastSeq, expectedSeq)
						return
					}
					batch.Queue(reactorProgressSQL, reactor, shard, lastSeq, expectedSeq)
					for _, w := range writes {
						batch.Queue(w.sql, w.args...)
					}
					batch.Queue(`
					DELETE FROM urdr_failures
					WHERE name = $1 AND shard = $2 AND (seq = 0 OR seq <= $3)`,
						reactor, shard, lastSeq)
					batch.Queue(`SELECT EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1)`, reactor)
				}, func(br pgx.BatchResults, statements int) error {
					var recorded bool
					if alone {
						return br.QueryRow().Scan(&recorded, &pausedNow)
					}
					if err := br.QueryRow().Scan(&recorded); err != nil {
						return err
					}
					for range statements - 2 {
						if _, err := br.Exec(); err != nil {
							return err
						}
					}
					return br.QueryRow().Scan(&pausedNow)
				})
				if moved = isPositionMoved(err); moved {
					return nil
				}
				return err
			})
			committed := werr == nil && !moved
			if cancel != nil {
				cancel()
			}
			if werr != nil {
				return done, false, werr
			}
			if !committed {
				// Lost CAS race; stop processing remaining events.
				return done, false, rerr
			}
			done += n
			expectedSeq = lastSeq
			remaining = remaining[n:]
			s.announce(coord.NoticeAdvanced)
			if pausedNow {
				return done, true, rerr
			}
		}
		if rerr != nil {
			return done, false, rerr
		}
		if n == 0 {
			break
		}
	}
	return done, false, nil
}

// Reached reports whether follower name has passed every key in keys.
func (s *Store) Reached(ctx context.Context, name string, keys []store.EventKey) (bool, error) {
	if len(keys) == 0 {
		return true, nil
	}
	shards := make([]int16, 0, len(keys))
	need := make(map[int16]uint64, len(keys))
	for _, k := range keys {
		if k.Seq == 0 {
			continue
		}
		if k.Seq > need[k.Shard] {
			if _, ok := need[k.Shard]; !ok {
				shards = append(shards, k.Shard)
			}
			need[k.Shard] = k.Seq
		}
	}
	if len(shards) == 0 {
		return true, nil
	}
	positions, err := s.FollowerPositions(ctx, name, shards)
	if err != nil {
		return false, err
	}
	allReached := true
	for _, p := range positions {
		req := need[p.Shard]
		if req > p.Head {
			return false, store.ErrUnknownPosition
		}
		if p.Seq < req {
			allReached = false
		}
	}
	if len(positions) < len(shards) {
		return false, store.ErrUnknownPosition
	}
	return allReached, nil
}

// FollowerPositions reads only the requested shard heads and checkpoints.
func (s *Store) FollowerPositions(ctx context.Context, name string, shards []int16) ([]store.FollowerPosition, error) {
	if len(shards) == 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT s.shard, s.seq, COALESCE(f.seq, 0),
  EXISTS (SELECT 1 FROM urdr_paused p WHERE p.name=$1)
 FROM urdr_shards s LEFT JOIN urdr_followers f ON f.name=$1 AND f.shard=s.shard
 WHERE s.shard=ANY($2) ORDER BY s.shard`, name, shards)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var positions []store.FollowerPosition
	for rows.Next() {
		var p store.FollowerPosition
		var head, seq int64
		if err := rows.Scan(&p.Shard, &head, &seq, &p.Paused); err != nil {
			return nil, err
		}
		p.Head, p.Seq = uint64(head), uint64(seq)
		positions = append(positions, p)
	}
	return positions, rows.Err()
}

// RetryReaction retries a skipped event for reactor outside a write tx, then
// deletes the skipped record and applies write atomically.
func (s *Store) RetryReaction(ctx context.Context, reactor string, key store.EventKey, react store.RetryFunc) error {
	lease, err := waitForLease(ctx, fmt.Sprintf("urdr:retry:%s:%s", reactor, key), s.AcquireLease)
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release(context.Background()) }()

	var exists bool
	if err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM urdr_skipped WHERE name = $1 AND shard = $2 AND seq = $3)`,
		reactor, key.Shard, int64(key.Seq),
	).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return store.ErrNotSkipped
	}
	rec, err := s.Event(ctx, key)
	deleted := errors.Is(err, store.ErrUnknownPosition)
	if err != nil && !deleted {
		return err
	}
	var write func(context.Context, store.Writer) error
	if !deleted {
		write, err = react(ctx, rec)
		if err != nil {
			return err
		}
	}
	return retakingKeys(ctx, func(ctx context.Context) error {
		return s.runTx(ctx, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx,
				`DELETE FROM urdr_skipped WHERE name = $1 AND shard = $2 AND seq = $3`,
				reactor, key.Shard, int64(key.Seq),
			)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return store.ErrNotSkipped
			}
			if deleted {
				_, err = tx.Exec(ctx,
					`DELETE FROM urdr_steps WHERE reactor = $1 AND shard = $2 AND seq = $3`,
					reactor, key.Shard, int64(key.Seq),
				)
				return err
			}
			if write == nil {
				return nil
			}
			// What write executes is urdr's own, and is sent together.
			kept := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx}
			if err := kept.run(func() error { return write(ctx, kept) }); err != nil {
				return err
			}
			return kept.flush(ctx)
		})
	})
}

// Retry forgets a skipped event for name and passes it to apply in one tx.
// What apply executes is sent together, as a projection's round is.
func (s *Store) Retry(ctx context.Context, name string, key store.EventKey, apply func(context.Context, store.Tx, store.Record) error) error {
	return runApplied(func(sent bool) error {
		return s.runTx(ctx, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx,
				`DELETE FROM urdr_skipped WHERE name = $1 AND shard = $2 AND seq = $3`,
				name, key.Shard, int64(key.Seq),
			)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return store.ErrNotSkipped
			}
			rec, err := s.eventTx(ctx, tx, key)
			if errors.Is(err, store.ErrUnknownPosition) {
				return nil
			}
			if err != nil {
				return err
			}
			kept := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx, direct: sent}
			if err := kept.applied(func() error { return apply(ctx, kept, rec) }); err != nil {
				return err
			}
			return kept.sent(ctx)
		})
	})
}

func (s *Store) eventTx(ctx context.Context, tx pgx.Tx, key store.EventKey) (store.Record, error) {
	var rec store.Record
	var ver, seq int64
	var causedBy string
	err := tx.QueryRow(ctx, `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
		FROM urdr_events WHERE shard = $1 AND seq = $2`,
		key.Shard, int64(key.Seq),
	).Scan(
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

// SkipFailed skips the failing event for projection, advances its shard cursor,
// clears the failure, and records RequestSkipFailed.
func (s *Store) SkipFailed(ctx context.Context, projection string, key store.EventKey, actor string) error {
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		var sh int16
		var fSeq int64
		var fErr string
		var qErr error
		if key.IsZero() {
			qErr = tx.QueryRow(ctx, `
				SELECT shard, seq, error FROM urdr_failures
				WHERE name = $1 AND seq > 0
				ORDER BY shard LIMIT 1`, projection,
			).Scan(&sh, &fSeq, &fErr)
		} else {
			qErr = tx.QueryRow(ctx, `
				SELECT shard, seq, error FROM urdr_failures
				WHERE name = $1 AND shard = $2 AND seq = $3`,
				projection, key.Shard, int64(key.Seq),
			).Scan(&sh, &fSeq, &fErr)
		}
		if errors.Is(qErr, pgx.ErrNoRows) {
			return store.ErrNotFailing
		}
		if qErr != nil {
			return qErr
		}
		var curSeq int64
		err := tx.QueryRow(ctx,
			`SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2`,
			projection, sh,
		).Scan(&curSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			curSeq = 0
		} else if err != nil {
			return err
		}
		if fSeq <= curSeq {
			return store.ErrNotFailing
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO urdr_skipped (name, shard, seq, error, recorded_at)
			VALUES ($1, $2, $3, $4, now()) ON CONFLICT (name, shard, seq) DO UPDATE SET error = EXCLUDED.error, recorded_at = EXCLUDED.recorded_at `,
			projection, sh, fSeq, fErr,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO urdr_followers (name, shard, seq, updated_at)
			VALUES ($1, $2, $3, now()) ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, updated_at = EXCLUDED.updated_at `,
			projection, sh, fSeq,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`DELETE FROM urdr_failures WHERE name = $1 AND shard = $2`,
			projection, sh,
		); err != nil {
			return err
		}
		return recordInstantRequestTx(ctx, tx, store.RequestSkipFailed, projection, store.EventKey{Shard: sh, Seq: uint64(fSeq)}, actor)
	})
	if err != nil {
		return err
	}
	s.announce(coord.NoticeAdvanced, coord.NoticeResumed)
	return nil
}

// SkipReaction skips the failing event for reactor (refusing if paused).
func (s *Store) SkipReaction(ctx context.Context, reactor string, key store.EventKey, actor string) error {
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		var isPaused bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1)`, reactor,
		).Scan(&isPaused); err != nil {
			return err
		}
		if isPaused {
			return store.ErrNotFailing
		}
		var sh int16
		var fSeq int64
		var fErr string
		var qErr error
		if key.IsZero() {
			qErr = tx.QueryRow(ctx, `
				SELECT shard, seq, error FROM urdr_failures
				WHERE name = $1 AND seq > 0
				ORDER BY shard LIMIT 1`, reactor,
			).Scan(&sh, &fSeq, &fErr)
		} else {
			qErr = tx.QueryRow(ctx, `
				SELECT shard, seq, error FROM urdr_failures
				WHERE name = $1 AND shard = $2 AND seq = $3`,
				reactor, key.Shard, int64(key.Seq),
			).Scan(&sh, &fSeq, &fErr)
		}
		if errors.Is(qErr, pgx.ErrNoRows) {
			return store.ErrNotFailing
		}
		if qErr != nil {
			return qErr
		}
		var curSeq int64
		err := tx.QueryRow(ctx,
			`SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2`,
			reactor, sh,
		).Scan(&curSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			curSeq = 0
		} else if err != nil {
			return err
		}
		if fSeq <= curSeq {
			return store.ErrNotFailing
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO urdr_skipped (name, shard, seq, error, recorded_at)
			VALUES ($1, $2, $3, $4, now()) ON CONFLICT (name, shard, seq) DO UPDATE SET error = EXCLUDED.error, recorded_at = EXCLUDED.recorded_at `,
			reactor, sh, fSeq, fErr,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO urdr_followers (name, shard, seq, updated_at)
			VALUES ($1, $2, $3, now()) ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, updated_at = EXCLUDED.updated_at `,
			reactor, sh, fSeq,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`DELETE FROM urdr_failures WHERE name = $1 AND shard = $2`,
			reactor, sh,
		); err != nil {
			return err
		}
		return recordInstantRequestTx(ctx, tx, store.RequestSkipFailed, reactor, store.EventKey{Shard: sh, Seq: uint64(fSeq)}, actor)
	})
	if err != nil {
		return err
	}
	s.announce(coord.NoticeResumed)
	return nil
}

// Seed initializes the shard cursors of each reactor that has none, in
// one transaction.
func (s *Store) Seed(ctx context.Context, newEventsOnly map[string]bool) error {
	if len(newEventsOnly) == 0 {
		return nil
	}
	reactors := slices.Sorted(maps.Keys(newEventsOnly))
	fromNow := make([]bool, len(reactors))
	for i, reactor := range reactors {
		fromNow[i] = newEventsOnly[reactor]
	}
	// One statement, which sees the shards as they are at one moment: a
	// reactor that has a shard has them all, and one that another process
	// seeds meanwhile keeps that process's rows. A process seeds once, as
	// it starts, so the statement is not prepared. The rows are in one
	// order, so that two processes seeding wait for each other in turn.
	return retryTx(ctx, func() error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO urdr_followers (name, shard, seq, updated_at)
			SELECT r.name, s.shard, CASE WHEN r.from_now THEN s.seq ELSE 0 END, now()
			FROM unnest($1::TEXT[], $2::BOOL[]) AS r(name, from_now), urdr_shards s
			WHERE NOT EXISTS (SELECT 1 FROM urdr_followers f WHERE f.name = r.name)
			ORDER BY r.name, s.shard
			ON CONFLICT (name, shard) DO NOTHING`, once, reactors, fromNow)
		return err
	})
}

// Progress reports aggregate follower progress across all shards in O(shards).
func (s *Store) Progress(ctx context.Context, name string) (store.Progress, error) {
	var totalPassed, behind int64
	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(COALESCE(f.seq, 0)), 0),
			COALESCE(SUM(GREATEST(s.seq - COALESCE(f.seq, 0), 0)), 0)
		FROM urdr_shards s
		LEFT JOIN urdr_followers f ON f.name = $1 AND f.shard = s.shard`, name,
	).Scan(&totalPassed, &behind); err != nil {
		return store.Progress{}, err
	}
	p := store.Progress{
		TotalEvents: uint64(totalPassed),
		Behind:      uint64(behind),
	}
	if behind > 0 {
		var oldest *time.Time
		if err := s.pool.QueryRow(ctx, `
			SELECT MIN(e.recorded_at)
			FROM urdr_shards s
			LEFT JOIN urdr_followers f ON f.name = $1 AND f.shard = s.shard
			JOIN LATERAL (
				SELECT recorded_at FROM urdr_events
				WHERE shard = s.shard AND seq > COALESCE(f.seq, 0)
				ORDER BY seq ASC LIMIT 1
			) e ON true
			WHERE s.seq > COALESCE(f.seq, 0)`, name,
		).Scan(&oldest); err != nil {
			return store.Progress{}, err
		}
		if oldest != nil {
			p.Oldest = *oldest
		}
	}
	return p, nil
}

// Skip records an event a follower gave up on inside tx.
func (s *Store) Skip(ctx context.Context, tx store.Writer, name string, key store.EventKey, reason string) error {
	return tx.Exec(ctx, `
		INSERT INTO urdr_skipped (name, shard, seq, error, recorded_at)
		VALUES ($1, $2, $3, $4, now()) ON CONFLICT (name, shard, seq) DO UPDATE SET error = EXCLUDED.error, recorded_at = EXCLUDED.recorded_at `,
		name, key.Shard, int64(key.Seq), reason,
	)
}

// Skipped lists events name gave up on.
func (s *Store) Skipped(ctx context.Context, name string) ([]store.Skipped, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT shard, seq, error, recorded_at
		FROM urdr_skipped
		WHERE name = $1
		ORDER BY recorded_at ASC, shard ASC, seq ASC`, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Skipped
	for rows.Next() {
		var sh int16
		var seq int64
		var sk store.Skipped
		if err := rows.Scan(&sh, &seq, &sk.Error, &sk.RecordedAt); err != nil {
			return nil, err
		}
		sk.Key = store.EventKey{Shard: sh, Seq: uint64(seq)}
		out = append(out, sk)
	}
	return out, rows.Err()
}

// ReportFailure records that follower f.Name failed on f.Key.
func (s *Store) ReportFailure(ctx context.Context, reactor string, f store.Failure) (store.Failure, bool, error) {
	var recorded store.Failure
	var paused bool
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		recorded = store.Failure{}
		paused = false
		if reactor != "" {
			if err := tx.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM urdr_paused WHERE name = $1)`, reactor,
			).Scan(&paused); err != nil {
				return err
			}
			if paused {
				return nil
			}
		}
		var curSeq int64
		err := tx.QueryRow(ctx,
			`SELECT seq FROM urdr_followers WHERE name = $1 AND shard = $2`,
			f.Name, f.Key.Shard,
		).Scan(&curSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			curSeq = 0
		} else if err != nil {
			return err
		}
		if f.Key.Seq > 0 && int64(f.Key.Seq) <= curSeq {
			return nil
		}
		var prevSeq int64
		var prevStopped bool
		var prevSince time.Time
		err = tx.QueryRow(ctx, `
			SELECT seq, stopped, since FROM urdr_failures
			WHERE name = $1 AND shard = $2`,
			f.Name, f.Key.Shard,
		).Scan(&prevSeq, &prevStopped, &prevSince)
		// PostgreSQL keeps microseconds: report the time it will store.
		now := time.Now().UTC().Truncate(time.Microsecond)
		since := now
		stopped := f.Stopped
		if err == nil {
			if prevStopped && !f.Stopped {
				return nil
			}
			if prevSeq == int64(f.Key.Seq) {
				since = prevSince
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO urdr_failures (name, shard, seq, error, stopped, since, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, error = EXCLUDED.error, stopped = EXCLUDED.stopped, since = EXCLUDED.since, updated_at = EXCLUDED.updated_at `,
			f.Name, f.Key.Shard, int64(f.Key.Seq), f.Error, stopped, since, now,
		); err != nil {
			return err
		}
		recorded = store.Failure{
			Name:      f.Name,
			Key:       f.Key,
			Error:     f.Error,
			Stopped:   stopped,
			Since:     since,
			UpdatedAt: now,
		}
		return nil
	})
	return recorded, paused, err
}

// Failures returns all recorded failures ordered by Name and Shard.
func (s *Store) Failures(ctx context.Context) ([]store.Failure, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT name, shard, seq, error, stopped, since, updated_at
		FROM urdr_failures
		ORDER BY name ASC, shard ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Failure
	for rows.Next() {
		var f store.Failure
		var sh int16
		var seq int64
		if err := rows.Scan(&f.Name, &sh, &seq, &f.Error, &f.Stopped, &f.Since, &f.UpdatedAt); err != nil {
			return nil, err
		}
		f.Key = store.EventKey{Shard: sh, Seq: uint64(seq)}
		out = append(out, f)
	}
	return out, rows.Err()
}

// Resume clears stopped failures for projection and announces NoticeResumed.
func (s *Store) Resume(ctx context.Context, projection, actor string) error {
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		var sh int16
		var seq int64
		err := tx.QueryRow(ctx, `
			SELECT shard, seq FROM urdr_failures
			WHERE name = $1 AND stopped = true
			ORDER BY shard LIMIT 1`, projection,
		).Scan(&sh, &seq)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotStopped
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`DELETE FROM urdr_failures WHERE name = $1 AND stopped = true`, projection,
		); err != nil {
			return err
		}
		return recordInstantRequestTx(ctx, tx, store.RequestResume, projection, store.EventKey{Shard: sh, Seq: uint64(seq)}, actor)
	})
	if err != nil {
		return err
	}
	s.announce(coord.NoticeResumed)
	return nil
}

// Pause pauses reactor across all shards and forgets its failures.
func (s *Store) Pause(ctx context.Context, reactor, actor string) error {
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO urdr_paused (name, paused_at) VALUES ($1, now()) ON CONFLICT (name) DO NOTHING`,
			reactor,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrPaused
		}
		if _, err := tx.Exec(ctx, `DELETE FROM urdr_failures WHERE name = $1`, reactor); err != nil {
			return err
		}
		return recordInstantRequestTx(ctx, tx, store.RequestPause, reactor, store.EventKey{}, actor)
	})
	if err != nil {
		return err
	}
	s.announce(coord.NoticeResumed)
	return nil
}

// Unpause resumes a paused reactor.
func (s *Store) Unpause(ctx context.Context, reactor, actor string) error {
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM urdr_paused WHERE name = $1`, reactor)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrNotPaused
		}
		return recordInstantRequestTx(ctx, tx, store.RequestResume, reactor, store.EventKey{}, actor)
	})
	if err != nil {
		return err
	}
	s.announce(coord.NoticeResumed)
	return nil
}

// Paused returns paused reactor names in byte order.
func (s *Store) Paused(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT name FROM urdr_paused ORDER BY name ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// Steps returns recorded reaction steps for (reactor, key).
func (s *Store) Steps(ctx context.Context, reactor string, key store.EventKey) ([]store.Step, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT step_name, result_type, data
		FROM urdr_steps
		WHERE reactor = $1 AND shard = $2 AND seq = $3
		ORDER BY step_name ASC`,
		reactor, key.Shard, int64(key.Seq),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Step
	for rows.Next() {
		st := store.Step{Reactor: reactor, Key: key}
		if err := rows.Scan(&st.Name, &st.Type, &st.Data); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// RecordStep records st unless one already exists for (reactor, key, name),
// and returns the step recorded. It is one statement: the primary key decides
// between two writers, so it needs no transaction around it.
func (s *Store) RecordStep(ctx context.Context, st store.Step) (store.Step, error) {
	out := store.Step{Reactor: st.Reactor, Key: st.Key, Name: st.Name}
	args := []any{st.Reactor, st.Key.Shard, int64(st.Key.Seq), st.Name}
	err := s.pool.QueryRow(ctx, `
		WITH ins AS (
			INSERT INTO urdr_steps (reactor, shard, seq, step_name, result_type, data, recorded_at)
			VALUES ($1, $2, $3, $4, $5, $6, now())
			ON CONFLICT (reactor, shard, seq, step_name) DO NOTHING
			RETURNING result_type, data
		)
		SELECT result_type, data FROM ins
		UNION ALL
		SELECT result_type, data FROM urdr_steps
		WHERE reactor = $1 AND shard = $2 AND seq = $3 AND step_name = $4`,
		append(args, st.Type, st.Data)...,
	).Scan(&out.Type, &out.Data)
	if errors.Is(err, pgx.ErrNoRows) {
		// Another writer's record committed after this statement began: it
		// stopped the insert and is not in the statement's snapshot.
		err = s.pool.QueryRow(ctx, `
			SELECT result_type, data FROM urdr_steps
			WHERE reactor = $1 AND shard = $2 AND seq = $3 AND step_name = $4`, args...,
		).Scan(&out.Type, &out.Data)
		if errors.Is(err, pgx.ErrNoRows) {
			return st, nil
		}
	}
	return out, err
}

// ForgetSteps deletes recorded steps for (reactor, key) inside tx.
func (s *Store) ForgetSteps(ctx context.Context, tx store.Writer, reactor string, key store.EventKey) error {
	return tx.Exec(ctx,
		`DELETE FROM urdr_steps WHERE reactor = $1 AND shard = $2 AND seq = $3`,
		reactor, key.Shard, int64(key.Seq),
	)
}

// Reset runs reset, clears all shard cursors, failures, and skipped events for
// projection, and announces NoticeResumed.
func (s *Store) Reset(ctx context.Context, projection string, tables []string, reset func(context.Context, store.Tx) error) error {
	lease, err := s.waitLease(ctx, "urdr:rebuild:"+projection)
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release(context.Background()) }()

	err = runApplied(func(sent bool) error {
		return s.runVersionedTx(ctx, projection, func(tx pgx.Tx, recorded readVersion) error {
			kept := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx, direct: sent, scripts: true}
			kept.versions = map[string]readVersion{projection: recorded}
			if err := kept.applied(func() error { return dropped(ctx, kept, tables, reset) }); err != nil {
				return err
			}
			for _, table := range []string{"urdr_followers", "urdr_failures", "urdr_skipped"} {
				if err := kept.Exec(ctx, `DELETE FROM `+table+` WHERE name = $1`, projection); err != nil {
					return keptFailure{err}
				}
			}
			if err := kept.sendScript(ctx); err != nil {
				return keptFailure{err}
			}
			releaseWith(tx, lease)
			return commitKept(ctx, tx, kept)
		})
	})
	if err != nil {
		return err
	}
	s.announce(coord.NoticeResumed)
	return nil
}

// dropped drops tables, the last first, and runs reset if there is one.
func dropped(ctx context.Context, tx store.Tx, tables []string, reset func(context.Context, store.Tx) error) error {
	for i := len(tables) - 1; i >= 0; i-- {
		if err := tx.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tables[i])); err != nil {
			return err
		}
	}
	if reset == nil {
		return nil
	}
	return reset(ctx, tx)
}

// Replay runs reset and applies all existing events of types in batches.
// What apply executes is sent with the next read of events.
func (s *Store) Replay(ctx context.Context, projection string, types, tables []string, reset func(context.Context, store.Tx) error, apply func(context.Context, store.Tx, []store.Record) error) error {
	lease, err := s.waitLease(ctx, "urdr:rebuild:"+projection)
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release(context.Background()) }()

	return runApplied(func(sent bool) error {
		return s.runVersionedTx(ctx, projection, func(tx pgx.Tx, recorded readVersion) error {
			typeSet := map[string]struct{}{}
			for _, t := range types {
				typeSet[t] = struct{}{}
			}
			// The reset's statements without arguments, a schema among them,
			// are one query; the others go with the read below.
			first := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx, direct: sent, scripts: true}
			first.versions = map[string]readVersion{projection: recorded}
			if err := first.applied(func() error { return dropped(ctx, first, tables, reset) }); err != nil {
				return err
			}
			if err := first.sendScript(ctx); err != nil {
				return keptFailure{err}
			}
			// The shards that hold events: a read of each of the others would
			// find nothing.
			batch := first.take()
			statements := batch.Len()
			batch.Queue(`
				SELECT n::INT2 FROM generate_series(0, $1::INT4) AS n
				WHERE EXISTS (SELECT 1 FROM urdr_events WHERE shard = n::INT2)
				ORDER BY n`, s.shards-1)
			br := tx.SendBatch(ctx, batch)
			if err := readKept(br, batch.QueuedQueries[:statements]); err != nil {
				_ = br.Close()
				return keptFailure{err}
			}
			rows, err := br.Query()
			if err != nil {
				_ = br.Close()
				return err
			}
			shards, err := pgx.CollectRows(rows, pgx.RowTo[int16])
			if cerr := br.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
			kept := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx, direct: sent}
			for _, sh := range shards {
				var afterSeq int64
				for {
					recs, err := replayed(ctx, kept, sh, afterSeq)
					if err != nil {
						return err
					}
					if len(recs) == 0 {
						break
					}
					afterSeq = int64(recs[len(recs)-1].Seq)
					filtered := recs
					if len(typeSet) > 0 {
						filtered = make([]store.Record, 0, len(recs))
						for _, r := range recs {
							if _, ok := typeSet[r.Stream.Type]; ok {
								filtered = append(filtered, r)
							}
						}
					}
					if len(filtered) > 0 {
						if err := kept.applied(func() error { return apply(ctx, kept, filtered) }); err != nil {
							return err
						}
					}
					if len(recs) < replayEvents {
						// The shard's last events.
						break
					}
				}
			}
			// What the last events' handlers executed goes with COMMIT, and
			// the lease's release after it.
			releaseWith(tx, lease)
			return commitKept(ctx, tx, kept)
		})
	})
}

// runVersionedTx runs fn in a SERIALIZABLE transaction whose BEGIN travels
// with the read of projection's version: a reset that asks for the version,
// to decide whether to build, costs no call.
func (s *Store) runVersionedTx(ctx context.Context, projection string, fn func(tx pgx.Tx, recorded readVersion) error) error {
	var recorded readVersion
	return s.runBegunTx(ctx, func(batch *pgx.Batch) {
		batch.Queue(projectionVersionSQL, projection)
	}, func(br pgx.BatchResults, _ int) error {
		recorded = readVersion{}
		err := br.QueryRow().Scan(&recorded.version.Version, &recorded.version.Digest)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		recorded.found = err == nil
		return err
	}, func(tx pgx.Tx) error { return fn(tx, recorded) })
}

// commitKept sends the statements kept keeps with the transaction's COMMIT.
// A statement that fails is a keptFailure.
func commitKept(ctx context.Context, tx pgx.Tx, kept *inlineTx) error {
	return tx.(*begunTx).commitWith(ctx, kept.take(), func(br pgx.BatchResults, statements []*pgx.QueuedQuery) error {
		if err := readKept(br, statements); err != nil {
			return keptFailure{err}
		}
		return nil
	})
}

// readVersion is a projection's version as a transaction read it.
type readVersion struct {
	version store.ProjectionVersion
	found   bool
}

const projectionVersionSQL = `SELECT version, digest FROM urdr_projection_versions WHERE name = $1`

// replayEvents is how many events a replay reads and applies at a time.
const replayEvents = 200

// replayed reads the events of shard after afterSeq that a replay applies
// next, and sends what the replay's handlers executed with that read.
func replayed(ctx context.Context, kept *inlineTx, shard int16, afterSeq int64) ([]store.Record, error) {
	batch := kept.take()
	statements := batch.Len()
	batch.Queue(`
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at)
		FROM urdr_events
		WHERE shard = $1 AND seq > $2
		ORDER BY seq ASC
		LIMIT $3`, shard, afterSeq, replayEvents)
	br := kept.tx.SendBatch(ctx, batch)
	if err := readKept(br, batch.QueuedQueries[:statements]); err != nil {
		_ = br.Close()
		return nil, keptFailure{err}
	}
	rows, err := br.Query()
	if err != nil {
		_ = br.Close()
		return nil, err
	}
	recs, err := scanRecords(rows)
	rows.Close()
	if cerr := br.Close(); err == nil {
		err = cerr
	}
	return recs, err
}

// ProjectionVersion returns the stored version for projection inside tx.
func (s *Store) ProjectionVersion(ctx context.Context, tx store.Tx, projection string) (store.ProjectionVersion, bool, error) {
	// A replay's transaction read the version as it began.
	if kept, ok := tx.(*inlineTx); ok {
		if read, ok := kept.versions[projection]; ok {
			delete(kept.versions, projection)
			return read.version, read.found, nil
		}
	}
	var v store.ProjectionVersion
	err := tx.QueryRow(ctx, projectionVersionSQL, projection).Scan(&v.Version, &v.Digest)
	if errors.Is(err, store.ErrNoRows) {
		return store.ProjectionVersion{}, false, nil
	}
	if err != nil {
		return store.ProjectionVersion{}, false, err
	}
	return v, true, nil
}

// ProjectionVersions returns the stored versions of projections.
func (s *Store) ProjectionVersions(ctx context.Context, projections []string) (map[string]store.ProjectionVersion, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT name, version, digest FROM urdr_projection_versions WHERE name = ANY($1)`, once, projections)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := make(map[string]store.ProjectionVersion, len(projections))
	for rows.Next() {
		var name string
		var v store.ProjectionVersion
		if err := rows.Scan(&name, &v.Version, &v.Digest); err != nil {
			return nil, err
		}
		versions[name] = v
	}
	return versions, rows.Err()
}

// SetProjectionVersion stores the version for projection inside tx.
func (s *Store) SetProjectionVersion(ctx context.Context, tx store.Tx, projection string, v store.ProjectionVersion) error {
	// What the transaction read as it began is not the version from here.
	if kept, ok := tx.(*inlineTx); ok {
		delete(kept.versions, projection)
	}
	return tx.Exec(ctx, `
		INSERT INTO urdr_projection_versions (name, version, digest)
		VALUES ($1, $2, $3) ON CONFLICT (name) DO UPDATE SET version = EXCLUDED.version, digest = EXCLUDED.digest `,
		projection, v.Version, v.Digest,
	)
}

// commitApplied runs apply, a projection's round, in the transaction tx that
// read the round's events, and commits it. What apply gives Exec is kept and
// sent with the statement checkpoint queues and with COMMIT, in one round
// trip; read reads the checkpoint's result. A read through the Tx, or pgx's
// transaction (Tx), sends what was kept first, and every statement after it
// as it is executed.
//
// A kept statement that fails is not the failure of the Exec that gave it,
// so apply cannot say which event's it was: the round then fails with a
// keptFailure, and is to be run again with sent set, which sends each
// statement as it is executed.
func commitApplied(ctx context.Context, tx pgx.Tx, sent bool, apply func(store.Tx) error, checkpoint func(*pgx.Batch), read func(pgx.BatchResults) error) error {
	kept := &inlineTx{pgxTx: pgxTx{tx: tx}, ctx: ctx, direct: sent}
	if err := kept.applied(func() error { return apply(kept) }); err != nil {
		return err
	}
	batch := kept.take()
	checkpoint(batch)
	return tx.(*begunTx).commitWith(ctx, batch, func(br pgx.BatchResults, statements []*pgx.QueuedQuery) error {
		if err := readKept(br, statements[:len(statements)-1]); err != nil {
			return keptFailure{err}
		}
		return read(br)
	})
}

// keptFailure is the failure of a statement a round kept and sent later.
type keptFailure struct{ error }

// applied runs apply, which was given t. A statement of it that was sent
// and failed is a keptFailure, whatever apply returned.
func (t *inlineTx) applied(apply func() error) error {
	err := apply()
	if t.failed != nil {
		return keptFailure{t.failed}
	}
	return err
}

// sent sends the kept statements. A statement that fails is a keptFailure.
func (t *inlineTx) sent(ctx context.Context) error {
	if err := t.flush(ctx); err != nil {
		return keptFailure{err}
	}
	return nil
}

func (f keptFailure) Unwrap() error { return f.error }

// runApplied runs round, a projection's round that takes whether its
// statements are sent as they are executed. A round whose kept statement
// failed for what it is, refused by PostgreSQL or not sent by the driver, and
// not for another transaction, is run once more that way: the statement then
// fails in the Exec of its event. A round whose context ended is not.
func runApplied(round func(sent bool) error) error {
	err := round(false)
	ended := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	if kept := (keptFailure{}); errors.As(err, &kept) && !ended && !isRetryableTxErr(err) {
		return round(true)
	}
	return err
}
