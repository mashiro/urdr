package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// AdvanceShards coalesces bounded projection work across independent shards.
func (s *Store) AdvanceShards(ctx context.Context, projection string, shards []int16, limit int, versioned bool, apply store.AdvanceFunc) (int, error) {
	if limit <= 0 || len(shards) == 0 {
		return 0, nil
	}
	shards = slices.Clone(shards)
	slices.Sort(shards)
	shards = slices.Compact(shards)
	for _, sh := range shards {
		if sh < 0 || int(sh) >= s.shards {
			return 0, store.ErrUnknownPosition
		}
	}
	if len(shards) == 1 {
		return s.AdvanceShard(ctx, projection, shards[0], limit, versioned, apply)
	}
	// Every included shard receives at least one slot; never exceed the bound.
	if len(shards) > limit {
		shards = shards[:limit]
	}
	perShard := limit / len(shards)
	applied := 0
	resumed := false
	var round *tracing.Round
	err := s.runObservedTx(ctx, func(tx pgx.Tx) error {
		started := time.Now()
		applied = 0
		resumed = false
		cursors := make(map[int16]int64, len(shards))
		rows, err := tx.Query(ctx, `SELECT shard, seq FROM urdr_followers WHERE name=$1 AND shard=ANY($2)`, projection, shards)
		if err != nil {
			return err
		}
		for rows.Next() {
			var sh int16
			var seq int64
			if err := rows.Scan(&sh, &seq); err != nil {
				rows.Close()
				return err
			}
			cursors[sh] = seq
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		var version *store.ProjectionVersion
		if versioned {
			v := new(store.ProjectionVersion)
			err := tx.QueryRow(ctx, `SELECT version, digest FROM urdr_projection_versions WHERE name=$1`, projection).Scan(&v.Version, &v.Digest)
			if err == nil {
				version = v
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		var batch pgx.Batch
		for _, sh := range shards {
			batch.Queue(`SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
    command, run_id, caused_by, correlation_id, actor, trace_parent
    FROM urdr_events WHERE shard=$1 AND seq>$2 ORDER BY seq LIMIT $3`, sh, cursors[sh], perShard)
		}
		br := tx.SendBatch(ctx, &batch)
		var records []store.Record
		for range shards {
			rows, err := br.Query()
			if err != nil {
				_ = br.Close()
				return err
			}
			rs, err := scanRecords(rows)
			rows.Close()
			if err != nil {
				_ = br.Close()
				return err
			}
			records = append(records, rs...)
		}
		if err := br.Close(); err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}
		rctx, r := tracing.Advance(ctx, &s.tracer, tracing.KindProjection, projection, started)
		round = &r
		round.Read(records, false)
		if err := apply(rctx, &pgxTx{tx: tx}, records, version); err != nil {
			return err
		}
		// The sorted records give deterministic checkpoint lock ordering too.
		var writes pgx.Batch
		for i, rec := range records {
			if i+1 < len(records) && records[i+1].Shard == rec.Shard {
				continue
			}
			writes.Queue(`WITH advanced AS (
    INSERT INTO urdr_followers (name,shard,seq,updated_at) VALUES($1,$2,$3,now()) ON CONFLICT (name, shard) DO UPDATE SET seq = EXCLUDED.seq, updated_at = EXCLUDED.updated_at RETURNING seq
   ) DELETE FROM urdr_failures WHERE name=$1 AND shard=$2 AND (seq=0 OR seq<=$3)
    AND EXISTS(SELECT 1 FROM advanced) RETURNING stopped`, projection, rec.Shard, int64(rec.Seq))
		}
		br = tx.SendBatch(rctx, &writes)
		for range writes.Len() {
			var stopped bool
			err := br.QueryRow().Scan(&stopped)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				_ = br.Close()
				return err
			}
			resumed = resumed || stopped
		}
		if err := br.Close(); err != nil {
			return err
		}
		applied = len(records)
		return nil
	}, func(err error) {
		if round != nil {
			round.End(err)
			round = nil
		}
	})
	if err != nil {
		return 0, err
	}
	if applied > 0 {
		s.announce(coord.NoticeAdvanced)
		if resumed {
			s.announce(coord.NoticeResumed)
		}
	}
	return applied, nil
}
