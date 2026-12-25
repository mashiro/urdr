package postgres

import (
	"context"
	"time"

	"github.com/mashiro/urdr/store"
)

// Activity counts events stored since since across time buckets of duration bucket.
func (s *database) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var total int64
	if err := s.pool.QueryRow(ctx, `SELECT COALESCE(SUM(seq), 0) FROM urdr_shards WHERE `+s.inEpoch()).Scan(&total); err != nil {
		return store.Activity{}, err
	}
	act := store.Activity{TotalEvents: uint64(total)}
	if limit <= 0 || bucket <= 0 {
		return act, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT stream_type, event_case, recorded_at
		FROM urdr_events e
		WHERE recorded_at >= $1 AND NOT `+erasingEvent+` AND `+s.inEpoch()+`
		ORDER BY recorded_at DESC
		LIMIT $2`,
		since.UTC(), limit+1,
	)
	if err != nil {
		return store.Activity{}, err
	}
	defer rows.Close()
	type countKey struct {
		bucket int
		typ    string
		ev     string
	}
	counts := map[countKey]int{}
	n := 0
	for rows.Next() {
		var typ, ev string
		var at time.Time
		if err := rows.Scan(&typ, &ev, &at); err != nil {
			return store.Activity{}, err
		}
		n++
		if n > limit {
			act.Partial = true
			break
		}
		b := int(at.Sub(since) / bucket)
		if b < 0 {
			b = 0
		}
		counts[countKey{bucket: b, typ: typ, ev: ev}]++
	}
	if err := rows.Err(); err != nil {
		return store.Activity{}, err
	}
	for k, c := range counts {
		act.Counts = append(act.Counts, store.ActivityCount{
			Bucket:     k.bucket,
			StreamType: k.typ,
			Event:      k.ev,
			Count:      c,
		})
	}
	return act, nil
}
