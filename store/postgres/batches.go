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
func (s *Store) AdvanceShards(ctx context.Context, projection string, shards []int16, limit int, versioned bool, apply store.AdvanceFunc) (int, bool, error) {
	if limit <= 0 || len(shards) == 0 {
		return 0, false, nil
	}
	shards = slices.Clone(shards)
	slices.Sort(shards)
	shards = slices.Compact(shards)
	for _, sh := range shards {
		if sh < 0 || int(sh) >= s.shards {
			return 0, false, store.ErrUnknownPosition
		}
	}
	if len(shards) == 1 {
		n, err := s.AdvanceShard(ctx, projection, shards[0], limit, versioned, apply)
		return n, n == limit, err
	}
	// Every included shard receives at least one slot; never exceed the bound.
	// The shards left out may have events, and so may one whose slots were
	// all filled.
	more := len(shards) > limit
	if more {
		shards = shards[:limit]
	}
	perShard := limit / len(shards)
	full := false
	applied := 0
	resumed := false
	var round *tracing.Round
	var started time.Time
	var version *store.ProjectionVersion
	var records []store.Record
	err := runApplied(func(sent bool) error {
		return s.runObservedBegunTx(ctx, func(batch *pgx.Batch) {
			started = time.Now()
			applied = 0
			resumed = false
			full = false
			if versioned {
				batch.Queue(`SELECT version, digest FROM urdr_projection_versions WHERE name=$1`, projection)
			}
			// One parameterized range per shard, returned as one ordered result.
			// The inner LIMIT applies independently to each shard.
			batch.Queue(`
WITH positions AS (
 INSERT INTO urdr_followers (name,shard,seq)
 SELECT $2, shard, 0 FROM unnest($1::smallint[]) AS shards(shard) ORDER BY shard
 ON CONFLICT (name,shard) DO UPDATE SET seq=urdr_followers.seq
 RETURNING shard,seq
)
SELECT events.*
FROM positions
CROSS JOIN LATERAL (
 SELECT e.shard, e.seq, e.stream_type, e.stream_id, e.version, e.event_case,
        e.data, e.recorded_at, e.command, e.run_id, e.caused_by,
        e.correlation_id, e.actor, e.trace_parent, COALESCE(e.stored_at, e.recorded_at)
 FROM urdr_events e
 WHERE e.shard=positions.shard AND e.seq>positions.seq
 ORDER BY e.seq LIMIT $3
) AS events
ORDER BY events.shard, events.seq`, shards, projection, perShard)
		}, func(br pgx.BatchResults, _ int) error {
			var err error
			records, version, err = readProjectionBatch(br, versioned)
			if err != nil {
				return err
			}
			for start := 0; start < len(records); {
				stop := start + 1
				for stop < len(records) && records[stop].Shard == records[start].Shard {
					stop++
				}
				full = full || stop-start == perShard
				start = stop
			}
			return nil
		}, func(tx pgx.Tx) error {
			rctx, r := tracing.Advance(ctx, &s.tracer, tracing.KindProjection, projection, started)
			round = &r
			round.Read(records, false)
			// Advance every included checkpoint and clear its failures in one
			// statement, retaining deterministic shard lock ordering.
			appliedShards := make([]int16, 0, len(shards))
			sequences := make([]int64, 0, len(shards))
			for i, rec := range records {
				if i+1 < len(records) && records[i+1].Shard == rec.Shard {
					continue
				}
				appliedShards = append(appliedShards, rec.Shard)
				sequences = append(sequences, int64(rec.Seq))
			}
			err := commitApplied(rctx, tx, sent, func(tx store.Tx) error { return apply(rctx, tx, records, version) }, func(batch *pgx.Batch) {
				batch.Queue(`
WITH advanced AS (
 INSERT INTO urdr_followers (name,shard,seq,updated_at)
 SELECT $1, p.shard, p.seq, now()
 FROM unnest($2::smallint[], $3::bigint[]) AS p(shard,seq)
 ORDER BY p.shard
 ON CONFLICT (name,shard) DO UPDATE SET seq=EXCLUDED.seq, updated_at=EXCLUDED.updated_at
 RETURNING shard,seq
)
DELETE FROM urdr_failures f USING advanced a
WHERE f.name=$1 AND f.shard=a.shard AND (f.seq=0 OR f.seq<=a.seq)
RETURNING f.stopped`, projection, appliedShards, sequences)
			}, func(br pgx.BatchResults) error {
				rows, err := br.Query()
				if err != nil {
					return err
				}
				defer rows.Close()
				for rows.Next() {
					var stopped bool
					if err := rows.Scan(&stopped); err != nil {
						return err
					}
					resumed = resumed || stopped
				}
				return rows.Err()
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
		return 0, more, nil
	}
	if err != nil {
		return 0, false, err
	}
	if applied > 0 {
		s.announce(coord.NoticeAdvanced)
		if resumed {
			s.announce(coord.NoticeResumed)
		}
	}
	return applied, more || full, nil
}

// readProjectionBatch reads the optional schema version and the ordered
// events for either one shard or a group of shards.
func readProjectionBatch(br pgx.BatchResults, versioned bool) ([]store.Record, *store.ProjectionVersion, error) {
	var version *store.ProjectionVersion
	if versioned {
		var v store.ProjectionVersion
		err := br.QueryRow().Scan(&v.Version, &v.Digest)
		if err == nil {
			version = &v
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, err
		}
	}
	rows, err := br.Query()
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	records, err := scanRecords(rows)
	if err != nil {
		return nil, nil, err
	}
	if len(records) == 0 {
		return nil, nil, errEmptyProjection
	}
	return records, version, nil
}
