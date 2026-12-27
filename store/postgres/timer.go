package postgres

import (
	"context"
	"encoding/json"
	"errors"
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
	err := retryTx(ctx, func() error {
		return c.db.tryTx(ctx, indexScansSQL, func(tx pgx.Tx) error {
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
				granted, err := c.granted(ctx, tx, change.GetSubscriber(), change.GetGrantId(), change.GetPosition())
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

// granted reads what allows the holder of a grant to act on one of its events.
// The lock on the lane orders that with everything that ends the grant.
func (c *cell) granted(ctx context.Context, tx pgx.Tx, name, id, pos string) (out cellstate.Granted, err error) {
	var shard int16
	var after, end uint64
	var raw []byte
	out.Subscriber = name
	err = tx.QueryRow(ctx, `SELECT shard,checkpoint,end_seq,catch_up,contract_id FROM urdr_grants`+currentGrant+` FOR UPDATE`, name, id).
		Scan(&shard, &after, &end, &raw, &out.ContractID)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	if err != nil {
		return out, err
	}
	if raw != nil {
		if json.Unmarshal(raw, &out.CatchUps) != nil || len(out.CatchUps) == 0 {
			return out, connect.NewError(connect.CodeDataLoss, "invalid grant")
		}
		after, end = 0, after
	}
	if out.Event, err = c.eventReader(ctx, tx, shard, after, end)(pos); err != nil {
		return out, err
	}
	contract, failure := cellstate.ContractKey(name), cellstate.FailureKey(name, out.CatchUps, out.Event)
	stored, err := readState(ctx, tx, 0, []string{contract})
	if err != nil {
		return out, err
	}
	failures, err := readState(ctx, tx, int32(shard), []string{failure})
	if err != nil {
		return out, err
	}
	out.Contract, out.Failure = stored[contract], failures[failure]
	return out, nil
}
