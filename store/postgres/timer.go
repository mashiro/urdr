package postgres

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// ChangeTimer checks the grant and writes the timer in one transaction. A
// worker that has begun may finish after a pause, as it may acknowledge the
// event.
func (c *cell) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if err := cellstate.CheckTimer(r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	j := cellstate.TimerShard(c.Shards(), r.GetTimer())
	var out *v.ChangeTimerResponse
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		t := cellstate.TimerTx{Source: c.source, Epoch: c.Epoch(), Shard: j, Read: func(keys ...string) ([]*v.StateEntry, error) {
			current, err := readState(ctx, tx, int32(j), keys)
			return cellstate.Entries(keys, current), err
		}}
		var now time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			return err
		}
		t.Now = now
		if change := r.GetReaction(); change != nil {
			_, _, granted, err := c.granted(ctx, tx, change.GetSubscriber(), change.GetGrantId(), change.GetPosition())
			if err != nil {
				return err
			}
			if t.Cause, err = granted.TimerCause(r.GetTimer(), change); err != nil {
				return err
			}
		}
		var changes []*v.StateChange
		var err error
		if out, changes, err = t.Change(r); err != nil || len(changes) == 0 {
			return err
		}
		return c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return out, nil
}
