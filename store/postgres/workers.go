package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mashiro/urdr/store"
)

// HeartbeatWorker uses database time to register and expire follower members.
func (s *Store) HeartbeatWorker(ctx context.Context, scope string, worker store.Worker, ttl time.Duration) ([]store.Worker, error) {
	if scope == "" || worker.ID == "" {
		return nil, errors.New("postgres: worker scope and ID must not be empty")
	}
	var members []store.Worker
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		members = nil
		var batch pgx.Batch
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
		br := tx.SendBatch(ctx, &batch)
		for range 2 {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return err
			}
		}
		rows, err := br.Query()
		if err != nil {
			_ = br.Close()
			return err
		}
		for rows.Next() {
			var m store.Worker
			var disabled []int64
			if err := rows.Scan(&m.ID, &disabled); err != nil {
				rows.Close()
				_ = br.Close()
				return err
			}
			for _, g := range disabled {
				m.Disabled = append(m.Disabled, int(g))
			}
			members = append(members, m)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_ = br.Close()
			return err
		}
		return br.Close()
	})
	return members, err
}
