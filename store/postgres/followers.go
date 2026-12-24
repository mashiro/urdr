package postgres

import (
	"context"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

// ShardHeads returns the current sequence number of every shard.
func (s *database) ShardHeads(ctx context.Context) ([]uint64, error) {
	rows, err := s.pool.Query(ctx, `SELECT shard, seq, `+currentEpoch+` FROM urdr_shards ORDER BY shard`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	heads := make([]uint64, s.shards)
	for rows.Next() {
		var sh int16
		var seq int64
		var epoch string
		if err := rows.Scan(&sh, &seq, &epoch); err != nil {
			return nil, err
		}
		if err := s.known(epoch); err != nil {
			return nil, err
		}
		if int(sh) >= 0 && int(sh) < len(heads) {
			heads[sh] = uint64(seq)
		}
	}
	return heads, rows.Err()
}

const readShardAfterSQL = `
		SELECT shard, seq, stream_type, stream_id, version, event_case, data, recorded_at,
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at), epoch
		FROM urdr_events
		WHERE shard = $1 AND seq > $2
		ORDER BY seq ASC
		LIMIT $3`

// ReadShardAfter reads up to limit events on shard with seq > afterSeq.
func (s *database) ReadShardAfter(ctx context.Context, shard int16, afterSeq uint64, limit int) ([]store.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, readShardAfterSQL, shard, int64(afterSeq), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.scanRecords(rows)
}

func (s *database) scanRecords(rows pgx.Rows) ([]store.Record, error) {
	var out []store.Record
	for rows.Next() {
		rec, err := s.scanRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (s *database) readLatest(ctx context.Context, limit int, typ string) ([]store.Record, logcursor.Cursor, error) {
	heads, err := s.ShardHeads(ctx)
	if err != nil {
		return nil, nil, err
	}
	cursor := logcursor.Cursor{}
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
		       command, run_id, caused_by, correlation_id, actor, trace_parent, COALESCE(stored_at, recorded_at), epoch
		FROM urdr_events WHERE ($2::text='' OR stream_type=$2)
		ORDER BY recorded_at DESC, shard DESC, seq DESC
		LIMIT $1`, limit, typ,
	)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	recs, err := s.scanRecords(rows)
	if err != nil {
		return nil, nil, err
	}
	// The events were read after the heads: those appended in between come
	// after the cursor, and are left to the read that continues from it.
	recs = slices.DeleteFunc(recs, func(r store.Record) bool { return r.Seq > cursor[r.Shard] })
	slices.Reverse(recs)
	return recs, cursor, nil
}
