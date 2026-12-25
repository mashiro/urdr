package postgres

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// lockTimers lets the transaction begin after a running deletion or change of
// what streams allow, and keeps others out until its end. So the marks that it
// reads still hold when it commits. The order is that of lockOutWriters.
const lockTimers = `LOCK TABLE urdr_grants IN ROW SHARE MODE; LOCK TABLE urdr_cell_state IN ROW EXCLUSIVE MODE`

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
	err := retryTx(ctx, func() error {
		return c.db.tryTx(ctx, indexScansSQL+"; "+lockTimers, func(tx pgx.Tx) error {
			t := cellstate.TimerTx{Source: c.source, Epoch: c.Epoch(), Shard: j, Shards: c.Shards(), Mark: func(ref store.StreamRef) (cellstate.StreamMark, error) { return c.db.streamMark(ctx, tx, ref) }, Read: func(keys ...string) ([]*v.StateEntry, error) {
				current, err := readState(ctx, tx, int32(j), keys)
				return cellstate.Entries(keys, current), err
			}}
			var now time.Time
			if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
				return err
			}
			t.Now = now
			if change := r.GetReaction(); change != nil {
				_, granted, err := c.granted(ctx, tx, change.GetSubscriber(), change.GetGrantId(), change.GetPosition())
				if err != nil {
					return err
				}
				if t.Cause, err = granted.TimerCause(r.GetTimer(), change); err != nil {
					return err
				}
			}
			var err error
			out, err = t.Apply(r, func(w *v.ApplyStateRequest) error { return c.db.applyState(ctx, tx, w) })
			return err
		})
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return out, nil
}
