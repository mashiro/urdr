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
		var j int16
		var after, end uint64
		var raw []byte
		var id string
		var effects cellstate.PendingEffects
		err := tx.QueryRow(ctx, `SELECT shard,checkpoint,end_seq,catch_up,contract_id,pending_effects FROM urdr_grants`+currentGrant+` AND NOT paused FOR UPDATE`, r.GetSubscriber(), r.GetGrantId()).Scan(&j, &after, &end, &raw, &id, &effects)
		if errors.Is(err, pgx.ErrNoRows) {
			return connect.NewError(connect.CodeAborted, "stale or expired grant")
		}
		if err != nil {
			return err
		}
		var catch *cellstate.CatchUp
		if raw != nil {
			if json.Unmarshal(raw, &catch) != nil || catch == nil {
				return connect.NewError(connect.CodeDataLoss, "invalid grant")
			}
			after, end = 0, after
		}
		event, err := c.eventReader(ctx, tx, j, after, end)(cellstate.ActionPosition(r))
		if err != nil {
			return err
		}
		contract := cellstate.ContractKey(r.GetSubscriber())
		stored, err := readState(ctx, tx, 0, []string{contract})
		if err != nil {
			return err
		}
		if err := cellstate.EffectOwner(r, id, stored[contract], event, catch); err != nil {
			return err
		}
		key := cellstate.ActionKey(r)
		failure := cellstate.Settlement{Name: r.GetSubscriber(), CatchUp: catch}.Key()
		entries, err := readState(ctx, tx, int32(j), []string{key, failure})
		if err != nil {
			return err
		}
		if err := cellstate.CheckEffectDelivery(r, entries[failure]); err != nil {
			return err
		}
		out, next, err := cellstate.RecordEffect(entries[key], r)
		result = out
		if err != nil || next == nil {
			return err
		}
		if r.HasStep() {
			tag, err := tx.Exec(ctx, "INSERT INTO urdr_cell_state(shard,key,version,value) VALUES ($1,$2,1,$3) ON CONFLICT DO NOTHING", j, key, next.GetValue())
			if err == nil && tag.RowsAffected() == 0 {
				return connect.NewError(connect.CodeAborted, "another worker recorded the step")
			}
			return err
		}
		pending, err := effects.After(event, out)
		if err != nil {
			return err
		}
		marker, entry := cellstate.Outstanding(r.GetSubscriber(), out.GetRecord())
		_, err = tx.Exec(ctx, `WITH lane AS (
 UPDATE urdr_grants SET pending_effects=$5 WHERE name=$6 AND shard=$1),
 clear AS (DELETE FROM urdr_cell_state WHERE shard=$1 AND key=$7 AND $8::bigint=0)
 INSERT INTO urdr_cell_state(shard,key,version,value)
 SELECT $1,$2::text,$3::bigint,$4::bytea UNION ALL SELECT $1,$7,$8,$9::bytea WHERE $8<>0
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version,value=excluded.value`, j, key, next.GetVersion(), next.GetValue(), pending, r.GetSubscriber(), marker, entry.GetVersion(), entry.GetValue())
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
