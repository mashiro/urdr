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
		at, err := c.delivered(ctx, tx, r.GetSubscriber(), r.GetGrantId(), r.GetSend().GetPosition())
		if err != nil {
			return err
		}
		if at == nil || at.paused {
			return connect.NewError(connect.CodeAborted, "stale or expired grant")
		}
		j := at.shard
		contract := cellstate.ContractKey(r.GetSubscriber())
		stored, err := readState(ctx, tx, 0, []string{contract})
		if err != nil {
			return err
		}
		if err := cellstate.EffectOwner(r, at.contract, stored[contract], at.event, at.catch); err != nil {
			return err
		}
		key := cellstate.EffectKey(r.GetSend())
		entries, err := readState(ctx, tx, int32(j), []string{key})
		if err != nil {
			return err
		}
		out, writes, err := cellstate.RecordEffect(entries[key], r)
		result = out
		if err != nil || len(writes) == 0 {
			return err
		}
		batch := new(pgx.Batch)
		for _, w := range writes {
			if w.Next == nil {
				batch.Queue("DELETE FROM urdr_cell_state WHERE shard=$1 AND key=$2", j, w.Key)
				continue
			}
			batch.Queue(`INSERT INTO urdr_cell_state(shard,key,version,value) VALUES($1,$2,$3,$4)
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version,value=excluded.value`, j, w.Key, w.Next.GetVersion(), w.Next.GetValue())
		}
		return tx.SendBatch(ctx, batch).Close()
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return result, nil
}

// deliveredEvent is what a grant that is still valid says about an event.
type deliveredEvent struct {
	shard    int16
	paused   bool
	contract string
	catch    *cellstate.CatchUp
	// event is nil when it is deleted.
	event *v.ClusterRecord
}

// delivered locks the grant until the transaction ends, so that neither an
// acknowledgement nor the next owner can come between. It is nil for a grant
// that is not valid any more.
func (c *cell) delivered(ctx context.Context, tx pgx.Tx, name, grant, position string) (*deliveredEvent, error) {
	var at deliveredEvent
	var after, end uint64
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT shard,checkpoint,end_seq,catch_up,contract_id,paused FROM urdr_grants`+currentGrant+` FOR SHARE`, name, grant).
		Scan(&at.shard, &after, &end, &raw, &at.contract, &at.paused)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if raw != nil {
		if json.Unmarshal(raw, &at.catch) != nil || at.catch == nil {
			return nil, connect.NewError(connect.CodeDataLoss, "invalid grant")
		}
		after, end = 0, after
	}
	at.event, err = c.eventReader(ctx, tx, at.shard, after, end)(position)
	return &at, err
}

// ApplyDelivery changes state under the grant that delivered an event.
func (c *cell) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	if err := cellstate.CheckWork(c, r); err != nil {
		return nil, err
	}
	w := r.GetWork()
	if err := emission.CheckState(c.Epoch(), w); err != nil {
		return nil, err
	}
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		at, err := c.delivered(ctx, tx, w.GetSubscriber(), w.GetGrantId(), w.GetPosition())
		if err != nil {
			return err
		}
		if at == nil {
			return cellstate.StaleWork()
		}
		contract, failure := cellstate.ContractKey(w.GetSubscriber()), cellstate.WorkFailure(w.GetSubscriber(), at.catch)
		stored, err := readState(ctx, tx, 0, []string{contract})
		if err != nil {
			return err
		}
		failures, err := readState(ctx, tx, int32(at.shard), []string{failure})
		if err != nil {
			return err
		}
		if err := cellstate.WorkOwner(w, at.contract, stored[contract], failures[failure], at.event, at.catch); err != nil {
			return err
		}
		return c.db.applyState(ctx, tx, cellstate.Changes(r))
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.ApplyDeliveryResponse{}, nil
}
