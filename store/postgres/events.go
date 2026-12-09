package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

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
		var q string
		if r.DataOnly {
			q = `SELECT version, seq, data, event_case FROM urdr_events
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND version > $4 AND ($5::INT8 = 0 OR version < $5)
				ORDER BY version ` + order + limitSQL
		} else {
			q = `SELECT version, seq, data, event_case, recorded_at,
				        command, run_id, caused_by, correlation_id, actor, trace_parent
				FROM urdr_events
				WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
				  AND version > $4 AND ($5::INT8 = 0 OR version < $5)
				ORDER BY version ` + order + limitSQL
		}
		rows, err := s.pool.Query(ctx, q, args...)
		if err != nil {
			yield(store.Record{}, err)
			return
		}
		defer rows.Close()
		for rows.Next() {
			rec := store.Record{Stream: stream, Shard: shard}
			var ver, seq int64
			if r.DataOnly {
				if err := rows.Scan(&ver, &seq, &rec.Data, &rec.Case); err != nil {
					yield(store.Record{}, err)
					return
				}
			} else {
				var causedBy string
				if err := rows.Scan(
					&ver, &seq, &rec.Data, &rec.Case, &rec.RecordedAt,
					&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy,
					&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext,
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
	rows, err := s.pool.Query(ctx, `
		WITH snap AS (
			SELECT version, data FROM urdr_snapshots
			WHERE shard = $1 AND stream_type = $2 AND stream_id = $3 AND state_version = $4
			  AND ($5::INT8 = 0 OR version <= $5)
		)
		SELECT 0::INT2 AS kind, version, 0::INT8 AS seq, data, ''::TEXT AS event_case
		FROM snap
		UNION ALL
		SELECT 1::INT2 AS kind, version, seq, data, event_case
		FROM urdr_events
		WHERE shard = $1 AND stream_type = $2 AND stream_id = $3
		  AND version > COALESCE((SELECT version FROM snap), 0)
		  AND ($5::INT8 = 0 OR version <= $5)
		ORDER BY kind, version`,
		shard, stream.Type, stream.ID, stateVersion, upToArg,
	)
	if err != nil {
		return store.Snapshot{}, false, nil, err
	}
	defer rows.Close()
	var snap store.Snapshot
	var hasSnap bool
	var records []store.Record
	for rows.Next() {
		var kind int16
		var ver, seq int64
		var data []byte
		var evCase string
		if err := rows.Scan(&kind, &ver, &seq, &data, &evCase); err != nil {
			return store.Snapshot{}, false, nil, err
		}
		if kind == 0 {
			snap = store.Snapshot{Version: uint64(ver), Data: data}
			hasSnap = true
			continue
		}
		records = append(records, store.Record{
			Stream:  stream,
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
	var rec store.Record
	var ver, seq int64
	var causedBy string
	err := s.pool.QueryRow(ctx, `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent
		FROM urdr_events
		WHERE shard = $1 AND seq = $2`,
		key.Shard, int64(key.Seq),
	).Scan(
		&rec.Shard, &seq, &rec.Stream.Type, &rec.Stream.ID, &ver,
		&rec.Case, &rec.Data, &rec.RecordedAt,
		&rec.Metadata.Command, &rec.Metadata.RunID, &causedBy,
		&rec.Metadata.CorrelationID, &rec.Metadata.Actor, &rec.TraceContext,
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
	var ver int64
	var data []byte
	err := s.pool.QueryRow(ctx, `
		SELECT version, data FROM urdr_snapshots
		WHERE shard = $1 AND stream_type = $2 AND stream_id = $3 AND state_version = $4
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

// SaveSnapshot stores a snapshot unless a newer version is already stored.
func (s *Store) SaveSnapshot(ctx context.Context, stream store.StreamRef, stateVersion string, snap store.Snapshot) error {
	shard := store.Shard(stream, s.shards)
	return s.runTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO urdr_snapshots (shard, stream_type, stream_id, state_version, version, data, recorded_at)
			VALUES ($1, $2, $3, $4, $5, $6, now())
			ON CONFLICT (shard, stream_type, stream_id, state_version)
			DO UPDATE SET version = excluded.version, data = excluded.data, recorded_at = excluded.recorded_at
			WHERE excluded.version > urdr_snapshots.version`,
			shard, stream.Type, stream.ID, stateVersion, int64(snap.Version), snap.Data,
		)
		return err
	})
}

// Append atomically appends events across one or more streams, applies unique
// claims, inline views, and any raw SQL inline callback, and records the
// command outcome in one SERIALIZABLE transaction.
func (s *Store) Append(ctx context.Context, a store.Append, inline func(context.Context, store.Tx, []store.Record) error) ([]store.Record, error) {
	if len(a.Writes) == 0 {
		return nil, nil
	}
	// Validate and append a single stream in one CTE, including independent
	// view mutations when possible. Stateful callbacks use the general path.
	if len(a.Writes) == 1 && len(a.Writes[0].Events) > 0 &&
		a.Outcome == nil && len(a.Uniques) == 0 && inline == nil {
		recs, err := s.appendFast(ctx, a)
		if err == nil && len(recs) > 0 {
			s.announce(coord.NoticeEvents)
		}
		return recs, err
	}

	// New stream rows are claimed in a stable order across two-stream commands.
	order := make([]int, len(a.Writes))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		x, y := a.Writes[i].Stream, a.Writes[j].Stream
		if c := cmp.Compare(x.Type, y.Type); c != 0 {
			return c
		}
		return cmp.Compare(x.ID, y.ID)
	})

	var records []store.Record
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		records = records[:0]
		// 1. Deduplicate command key if provided.
		if a.Outcome != nil && a.Outcome.Key != "" {
			if claimed, err := claimOutcomeTx(ctx, tx, a.Outcome.Key, a.Retention); err != nil {
				return err
			} else if !claimed {
				return store.ErrDuplicateCommand
			}
		}

		// 2. Check deleted streams and expected versions, and read the transaction time.
		var now time.Time
		shardMap := map[int16]int64{}
		writeShards := make([]int16, len(a.Writes))
		for _, i := range order {
			w := a.Writes[i]
			sh := store.Shard(w.Stream, s.shards)
			writeShards[i] = sh
			var deleted bool
			var curVer int64
			query := `SELECT EXISTS (SELECT 1 FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3),
 COALESCE((SELECT version FROM urdr_streams WHERE stream_type=$2 AND stream_id=$3),0), now()`
			if w.Expected == 0 && len(w.Events) > 0 {
				// Claim a new stream without a negative predicate read. The
				// zero-version row is never visible unless its events commit.
				query = `WITH claimed AS (
 INSERT INTO urdr_streams (stream_type,stream_id,shard,version) VALUES ($2,$3,$1,0)
 ON CONFLICT (stream_type,stream_id) DO UPDATE SET version=urdr_streams.version
 RETURNING version
)
SELECT EXISTS(SELECT 1 FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3),
 (SELECT version FROM claimed), now()`
			}
			if err := tx.QueryRow(ctx, query, sh, w.Stream.Type, w.Stream.ID).Scan(&deleted, &curVer, &now); err != nil {
				return err
			}
			if deleted {
				return store.ErrDeleted
			}
			if uint64(curVer) != w.Expected {
				return store.ErrVersionConflict
			}
			if len(w.Events) > 0 {
				shardMap[sh] += int64(len(w.Events))
			}
		}

		// 3. Increment shard counters in ascending shard order (deadlock-free
		// for two-stream commands spanning different shards).
		shards := make([]int16, 0, len(shardMap))
		for sh := range shardMap {
			shards = append(shards, sh)
		}
		slices.Sort(shards)
		nextSeq := make(map[int16]uint64, len(shards))
		// The unique-key conflict path targets just this counter. A plain
		// UPDATE can become a sequential scan after ANALYZE and acquire a
		// relation-wide SERIALIZABLE predicate lock across unrelated shards.
		for _, sh := range shards {
			cnt := shardMap[sh]
			var endSeq int64
			if err := tx.QueryRow(ctx,
				`INSERT INTO urdr_shards (shard, seq) VALUES ($2, $1) ON CONFLICT (shard) DO UPDATE SET seq = urdr_shards.seq + EXCLUDED.seq RETURNING seq`,
				cnt, sh,
			).Scan(&endSeq); err != nil {
				return err
			}
			nextSeq[sh] = uint64(endSeq - cnt + 1)
		}

		// 4. Upsert urdr_streams and insert urdr_events via pgx.Batch.
		causedBy := a.Metadata.CausedBy.String()
		var batch pgx.Batch
		totalEvents := 0
		for _, w := range a.Writes {
			totalEvents += len(w.Events)
		}
		records = make([]store.Record, 0, totalEvents)
		var keys []store.EventKey

		for i, w := range a.Writes {
			if len(w.Events) == 0 {
				continue
			}
			sh := writeShards[i]
			newVer := w.Expected + uint64(len(w.Events))
			batch.Queue(`
				INSERT INTO urdr_streams (stream_type, stream_id, shard, version, updated_at)
				VALUES ($1, $2, $3, $4, $5) ON CONFLICT (stream_type, stream_id) DO UPDATE SET shard = EXCLUDED.shard, version = EXCLUDED.version, updated_at = EXCLUDED.updated_at `,
				w.Stream.Type, w.Stream.ID, sh, int64(newVer), now,
			)
			for j, ev := range w.Events {
				seq := nextSeq[sh]
				nextSeq[sh] = seq + 1
				ver := w.Expected + uint64(j) + 1
				batch.Queue(`
					INSERT INTO urdr_events
						(shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
						 command, run_id, caused_by, correlation_id, actor, trace_parent)
					VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
					sh, int64(seq), w.Stream.Type, w.Stream.ID, int64(ver),
					ev.Case, ev.Data, now,
					a.Metadata.Command, a.Metadata.RunID, causedBy,
					a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext,
				)
				rec := store.Record{
					Stream:       w.Stream,
					Version:      ver,
					Shard:        sh,
					Seq:          seq,
					RecordedAt:   now,
					Data:         ev.Data,
					Case:         ev.Case,
					TraceContext: a.TraceContext,
					Metadata:     a.Metadata,
					Decoded:      ev.Decoded,
				}
				records = append(records, rec)
				keys = append(keys, rec.Key())
			}
		}

		// 5. Queue Unique operations into the same batch.
		for _, u := range a.Uniques {
			if u.ReleaseAll {
				batch.Queue(
					`DELETE FROM urdr_unique WHERE stream_type = $1 AND stream_id = $2 AND namespace = $3`,
					u.Stream.Type, u.Stream.ID, u.Namespace,
				)
			}
			for _, v := range u.Release {
				batch.Queue(
					`DELETE FROM urdr_unique WHERE namespace = $1 AND value = $2 AND stream_type = $3 AND stream_id = $4`,
					u.Namespace, v, u.Stream.Type, u.Stream.ID,
				)
			}
			for _, v := range u.Claim {
				// Re-claiming a value already owned by the same stream is idempotent,
				// while claiming a value owned by another stream still triggers 23505.
				batch.Queue(
					`DELETE FROM urdr_unique WHERE namespace = $1 AND value = $2 AND stream_type = $3 AND stream_id = $4`,
					u.Namespace, v, u.Stream.Type, u.Stream.ID,
				)
				batch.Queue(
					`INSERT INTO urdr_unique (namespace, value, stream_type, stream_id) VALUES ($1, $2, $3, $4)`,
					u.Namespace, v, u.Stream.Type, u.Stream.ID,
				)
			}
		}

		// Precomputed views do not need a read before their writes.
		queueViews(&batch, a.Views)

		if inline == nil && a.Outcome != nil && a.Outcome.Key != "" {
			o := *a.Outcome
			o.Token = store.FormatToken(keys...)
			queueOutcome(&batch, o, now)
		}

		if batch.Len() > 0 {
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
		}

		// 6. Run optional inline callback (raw SQL or stateful inline Views).
		if inline != nil {
			if err := inline(ctx, &pgxTx{tx: tx}, records); err != nil {
				return err
			}
		}

		// 7. Complete the outcome after an inline callback. Without a callback,
		// it was already queued with the event and view writes.
		if inline != nil && a.Outcome != nil && a.Outcome.Key != "" {
			o := *a.Outcome
			o.Token = store.FormatToken(keys...)
			if err := upsertOutcomeTx(ctx, tx, o, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(records) > 0 {
		s.announce(coord.NoticeEvents)
	}
	return records, nil
}

// appendFast validates a single stream and assigns its shard sequence in one
// statement. Independent view writes can join that statement, guarded by ins,
// so a version conflict cannot commit a view change.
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
					ver AS (SELECT COALESCE((SELECT version FROM urdr_streams WHERE stream_type = $2 AND stream_id = $3), 0) AS v),
					s AS (
						INSERT INTO urdr_shards (shard, seq)
                        SELECT $1, 1 WHERE NOT EXISTS (SELECT 1 FROM del) AND (SELECT v FROM ver) = $4
                        ON CONFLICT (shard) DO UPDATE SET seq = urdr_shards.seq + EXCLUDED.seq
						RETURNING seq
					),
					st AS (
						INSERT INTO urdr_streams (stream_type, stream_id, shard, version, updated_at)
						SELECT $2, $3, $1, $4 + 1, now() FROM s ON CONFLICT (stream_type, stream_id) DO UPDATE SET shard = EXCLUDED.shard, version = EXCLUDED.version, updated_at = EXCLUDED.updated_at RETURNING updated_at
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
			a.Metadata.Command, a.Metadata.RunID, a.Metadata.CausedBy.String(), a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext}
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
				ver AS (SELECT COALESCE((SELECT version FROM urdr_streams WHERE stream_type = $2 AND stream_id = $3), 0) AS v),
				s AS (
					INSERT INTO urdr_shards (shard, seq)
                    SELECT $1, $5 WHERE NOT EXISTS (SELECT 1 FROM del) AND (SELECT v FROM ver) = $4
                    ON CONFLICT (shard) DO UPDATE SET seq = urdr_shards.seq + EXCLUDED.seq
					RETURNING seq
				),
				st AS (
					INSERT INTO urdr_streams (stream_type, stream_id, shard, version, updated_at)
					SELECT $2, $3, $1, $4 + $5, now() FROM s ON CONFLICT (stream_type, stream_id) DO UPDATE SET shard = EXCLUDED.shard, version = EXCLUDED.version, updated_at = EXCLUDED.updated_at RETURNING updated_at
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
			a.Metadata.Command, a.Metadata.RunID, a.Metadata.CausedBy.String(), a.Metadata.CorrelationID, a.Metadata.Actor, a.TraceContext}
	}
	var isDel bool
	var curVer int64
	var endSeq *int64
	var recordedAt *time.Time
	scan := func(row pgx.Row) error {
		return row.Scan(&isDel, &curVer, &endSeq, &recordedAt)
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
	viewSQL, viewArgs, combined := appendViewCTEs(a.Views, len(args))
	var err error
	if combined {
		// Include explicit SERIALIZABLE even when a pool overrides the session
		// default. All statements are sent together; Close confirms COMMIT before
		// records or notices escape. A cold prepared statement may need another
		// protocol synchronization before the batch executes.
		query += viewSQL + appendResultSQL(n)
		args = append(args, viewArgs...)
		err = retryTx(ctx, func() error {
			conn, err := s.pool.Acquire(ctx)
			if err != nil {
				return err
			}
			defer conn.Release()
			// A failed pipelined statement can skip COMMIT and leave the
			// transaction aborted. Roll back before pool release so retries
			// reuse a healthy connection instead of reconnecting each time.
			defer func() {
				if !conn.Conn().IsClosed() && conn.Conn().PgConn().TxStatus() != 'I' {
					cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
					defer cancel()
					_, _ = conn.Exec(cleanup, "ROLLBACK")
				}
			}()
			var batch pgx.Batch
			batch.Queue("BEGIN ISOLATION LEVEL SERIALIZABLE")
			batch.Queue(query, args...)
			batch.Queue("COMMIT")
			br := conn.SendBatch(ctx, &batch)
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return err
			}
			if err := scan(br.QueryRow()); err != nil {
				_ = br.Close()
				return err
			}
			return br.Close()
		})
		if err == nil {
			err = validate()
		}
	} else {
		query += appendResultSQL(n)
		err = s.runTx(ctx, func(tx pgx.Tx) error {
			if err := scan(tx.QueryRow(ctx, query, args...)); err != nil {
				return err
			}
			if err := validate(); err != nil {
				return err
			}
			return s.ApplyViewsTx(ctx, &pgxTx{tx: tx}, a.Views)
		})
	}
	if err != nil {
		return nil, err
	}
	records := make([]store.Record, n)
	startSeq := uint64(*endSeq - n + 1)
	for i, ev := range w.Events {
		records[i] = store.Record{Stream: w.Stream, Version: w.Expected + uint64(i) + 1,
			Shard: sh, Seq: startSeq + uint64(i), RecordedAt: *recordedAt,
			Data: ev.Data, Case: ev.Case, TraceContext: a.TraceContext, Metadata: a.Metadata, Decoded: ev.Decoded}
	}
	return records, nil
}

func appendResultSQL(n int64) string {
	if n == 1 {
		return ` SELECT EXISTS (SELECT 1 FROM del), (SELECT v FROM ver),
   (SELECT seq FROM ins), (SELECT recorded_at FROM ins)`
	}
	return ` SELECT EXISTS (SELECT 1 FROM del), (SELECT v FROM ver),
  (SELECT MAX(seq) FROM ins), (SELECT MIN(recorded_at) FROM ins)`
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

// Reject records a rejected command outcome under o.Key.
func (s *Store) Reject(ctx context.Context, o store.Outcome, retention time.Duration) error {
	return s.runTx(ctx, func(tx pgx.Tx) error {
		if claimed, err := claimOutcomeTx(ctx, tx, o.Key, retention); err != nil {
			return err
		} else if !claimed {
			return store.ErrDuplicateCommand
		}
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return err
		}
		return upsertOutcomeTx(ctx, tx, o, now)
	})
}

// Outcome returns the recorded outcome for key within retention.
func (s *Store) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	var o store.Outcome
	var st1, id1, st2, id2 string
	var v1, v2 int64
	var recordedAt time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT key, stream_type, stream_id, second_type, second_id,
		       version, second_ver, command, token, rejection, recorded_at, request_hash
		FROM urdr_commands WHERE key = $1`, key,
	).Scan(&o.Key, &st1, &id1, &st2, &id2, &v1, &v2, &o.Command, &o.Token, &o.Rejection, &recordedAt, &o.RequestHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Outcome{}, false, nil
	}
	if err != nil {
		return store.Outcome{}, false, err
	}
	if retention > 0 && time.Since(recordedAt) > retention {
		return store.Outcome{}, false, nil
	}
	if st1 != "" {
		o.Streams = append(o.Streams, store.StreamVersion{
			Stream:  store.StreamRef{Type: st1, ID: id1},
			Version: uint64(v1),
		})
	}
	if st2 != "" {
		o.Streams = append(o.Streams, store.StreamVersion{
			Stream:  store.StreamRef{Type: st2, ID: id2},
			Version: uint64(v2),
		})
	}
	return o, true, nil
}

// Purge deletes expired command outcomes older than retention.
func (s *Store) Purge(ctx context.Context, retention time.Duration) error {
	if retention <= 0 {
		return nil
	}
	cutoff := time.Now().Add(-retention)
	_, err := s.pool.Exec(ctx, `DELETE FROM urdr_commands WHERE recorded_at < $1`, cutoff)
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

// claimOutcomeTx reserves a key inside the outcome's transaction. An insert
// avoids the broad predicate locks of reading an absent key before writing it.
// The complete outcome replaces this reservation before commit.
func claimOutcomeTx(ctx context.Context, tx pgx.Tx, key string, retention time.Duration) (bool, error) {
	var cutoff *time.Time
	if retention > 0 {
		at := time.Now().Add(-retention)
		cutoff = &at
	}
	var claimed string
	err := tx.QueryRow(ctx, `INSERT INTO urdr_commands (key) VALUES ($1)
 ON CONFLICT (key) DO UPDATE SET recorded_at = EXCLUDED.recorded_at
 WHERE $2::timestamptz IS NOT NULL AND urdr_commands.recorded_at < $2
 RETURNING key`, key, cutoff).Scan(&claimed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func upsertOutcomeTx(ctx context.Context, tx pgx.Tx, o store.Outcome, now time.Time) error {
	var batch pgx.Batch
	queueOutcome(&batch, o, now)
	br := tx.SendBatch(ctx, &batch)
	_, err := br.Exec()
	closeErr := br.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func queueOutcome(batch *pgx.Batch, o store.Outcome, now time.Time) {
	var st1, id1, st2, id2 string
	var v1, v2 int64
	if len(o.Streams) > 0 {
		st1, id1, v1 = o.Streams[0].Stream.Type, o.Streams[0].Stream.ID, int64(o.Streams[0].Version)
	}
	if len(o.Streams) > 1 {
		st2, id2, v2 = o.Streams[1].Stream.Type, o.Streams[1].Stream.ID, int64(o.Streams[1].Version)
	}
	batch.Queue(`
		INSERT INTO urdr_commands (key, stream_type, stream_id, second_type, second_id,
			 version, second_ver, command, token, rejection, recorded_at, request_hash)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT (key) DO UPDATE SET stream_type = EXCLUDED.stream_type, stream_id = EXCLUDED.stream_id, second_type = EXCLUDED.second_type, second_id = EXCLUDED.second_id, version = EXCLUDED.version, second_ver = EXCLUDED.second_ver, command = EXCLUDED.command, token = EXCLUDED.token, rejection = EXCLUDED.rejection, recorded_at = EXCLUDED.recorded_at, request_hash = EXCLUDED.request_hash `,
		o.Key, st1, id1, st2, id2, v1, v2, o.Command, o.Token, o.Rejection, now, bytesOrEmpty(o.RequestHash),
	)
}

func bytesOrEmpty(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
