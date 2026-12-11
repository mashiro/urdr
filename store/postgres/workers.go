package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mashiro/urdr/store"
)

// HeartbeatWorker uses database time to register and expire follower
// members, in one round trip.
func (s *Store) HeartbeatWorker(ctx context.Context, scope string, worker store.Worker, ttl time.Duration) ([]store.Worker, error) {
	if scope == "" || worker.ID == "" {
		return nil, errors.New("postgres: worker scope and ID must not be empty")
	}
	var members []store.Worker
	err := s.runBatchTx(ctx, func(batch *pgx.Batch) {
		batch.Queue(`DELETE FROM urdr_workers WHERE scope=$1 AND expires_at<=now()`, scope)
		if ttl <= 0 {
			batch.Queue(`DELETE FROM urdr_workers WHERE scope=$1 AND id=$2`, scope, worker.ID)
		} else {
			disabled := make([]int64, len(worker.Disabled))
			for i, g := range worker.Disabled {
				disabled[i] = int64(g)
			}
			batch.Queue(`INSERT INTO urdr_workers (scope,id,disabled,expires_at)
    VALUES($1,$2,$3,now()+$4::INTERVAL) ON CONFLICT (scope, id) DO UPDATE SET disabled = EXCLUDED.disabled, expires_at = EXCLUDED.expires_at `, scope, worker.ID, disabled, ttl.String())
		}
		batch.Queue(`SELECT id,disabled FROM urdr_workers WHERE scope=$1 AND expires_at>now() ORDER BY id`, scope)
	}, func(br pgx.BatchResults, _ int) error {
		members = nil
		for range 2 {
			if _, err := br.Exec(); err != nil {
				return err
			}
		}
		rows, err := br.Query()
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var m store.Worker
			var disabled []int64
			if err := rows.Scan(&m.ID, &disabled); err != nil {
				return err
			}
			for _, g := range disabled {
				m.Disabled = append(m.Disabled, int(g))
			}
			members = append(members, m)
		}
		return rows.Err()
	})
	return members, err
}
