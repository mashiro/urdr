package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

func (c *cell) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if err := cellstate.CheckEffect(r); err != nil {
		return nil, err
	}
	var result *v.RecordEffectResponse
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		if err := emission.CheckState(c.Epoch(), r); err != nil {
			return err
		}
		j, paused, granted, err := c.granted(ctx, tx, r.GetSubscriber(), r.GetGrantId(), r.GetSend().GetPosition())
		if err != nil {
			return err
		}
		if paused {
			return staleGrant()
		}
		if err := granted.CheckEffect(r); err != nil {
			return err
		}
		key := cellstate.EffectKey(r.GetSend())
		entries, err := readState(ctx, tx, j, []string{key})
		if err != nil {
			return err
		}
		out, next, err := cellstate.RecordEffect(entries[key], r)
		result = out
		if err != nil || next == nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO urdr_cell_state(shard,key,version,value) VALUES($1,$2,$3,$4)
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version,value=excluded.value`, j, key, next.GetVersion(), next.GetValue())
		return err
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return result, nil
}

func staleGrant() error { return connect.NewError(connect.CodeAborted, "stale or expired grant") }

// granted reads what allows the holder of a grant to act on one of its events.
// The lock on the lane orders that with everything that ends the grant.
func (c *cell) granted(ctx context.Context, tx pgx.Tx, name, id, pos string) (j int32, paused bool, out cellstate.Granted, err error) {
	var shard int16
	var after, end uint64
	var raw []byte
	out.Subscriber = name
	err = tx.QueryRow(ctx, `SELECT shard,paused,checkpoint,end_seq,catch_up,contract_id FROM urdr_grants`+currentGrant+` FOR SHARE`, name, id).
		Scan(&shard, &paused, &after, &end, &raw, &out.ContractID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, out, staleGrant()
	}
	if err != nil {
		return 0, false, out, err
	}
	j = int32(shard)
	if raw != nil {
		if json.Unmarshal(raw, &out.CatchUp) != nil || out.CatchUp == nil {
			return 0, false, out, connect.NewError(connect.CodeDataLoss, "invalid grant")
		}
		after, end = 0, after
	}
	if out.Event, err = c.eventReader(ctx, tx, shard, after, end)(pos); err != nil {
		return 0, false, out, err
	}
	contract, failure := cellstate.ContractKey(name), cellstate.FailureKey(name, out.CatchUp)
	stored, err := readState(ctx, tx, 0, []string{contract})
	if err != nil {
		return 0, false, out, err
	}
	failures, err := readState(ctx, tx, j, []string{failure})
	if err != nil {
		return 0, false, out, err
	}
	out.Contract, out.Failure = stored[contract], failures[failure]
	return j, paused, out, nil
}
