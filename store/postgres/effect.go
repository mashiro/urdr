package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

func (c *cell) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if err := cellstate.CheckEffect(r); err != nil {
		return nil, err
	}
	var result *v.RecordEffectResponse
	var decided *outcome
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		result, decided = nil, nil
		if err := emission.CheckState(c.Epoch(), r); err != nil {
			return err
		}
		j, granted, err := c.granted(ctx, tx, r.GetSubscriber(), r.GetGrantId(), cellstate.ActionPosition(r))
		if err != nil {
			return err
		}
		if err := granted.CheckEffect(r); err != nil {
			return err
		}
		key := cellstate.ActionKey(r)
		entries, err := readState(ctx, tx, j, []string{key})
		if err != nil {
			return err
		}
		if begins := cellstate.Begins(entries[key], r); begins != nil {
			expires, err := cellatomic.OutcomeExpiry(begins, c.db.now(), c.db.OutcomeRetention())
			if err != nil {
				return err
			}
			if decided, err = c.begin(ctx, tx, c.db, begins, expires, false); err != nil || decided != nil {
				return err
			}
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
		pending, err := granted.Effects.After(granted.Event, out)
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
	if decided != nil {
		out, err := c.atomicResponse(ctx, *decided, nil, "", nil, true, true, nil)
		if err != nil {
			return nil, err
		}
		return v.RecordEffectResponse_builder{Decided: out}.Build(), nil
	}
	return result, nil
}

// begin records that a send begins (cellstate.Begins). If a command was decided for
// the effect, it returns the outcome of that one, and the send must not happen.
// waits is for a send without an end that waits for another owner (cellstate.WorkRepair).
func (b *binding) begin(ctx context.Context, tx pgx.Tx, s *database, r *v.CommitDecisionRequest, expires time.Time, waits bool) (*outcome, error) {
	event, err := b.eventKey(r.GetEffect().GetPosition())
	if err != nil {
		return nil, err
	}
	key := decisionKey(cellatomic.Home(r, store.StreamRef{}), r.GetCommandId(), false)
	o := outcome{Key: key, Epoch: b.tokens.Epoch(), Command: r.GetCommand(), Expires: storedTime(expires), TokenExpires: commandtoken.Expiry(s.recordedNow(), s.tokenLifetime),
		Source: &effectSource{Event: event, ProcessingID: r.GetEffect().GetProcessingId()}}
	tag, err := tx.Exec(ctx, `INSERT INTO urdr_commands (`+commandColumns+`, send_key, waits, recorded_at)
 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15::timestamptz, $16::int2, $17::int8, $18::text, $19, $20, now()) ON CONFLICT (key) DO NOTHING`,
		append(outcomeArgs(o), cellstate.SentRecordKey(r.GetCommandId()), waits)...)
	if err != nil || tag.RowsAffected() == 1 {
		return nil, err
	}
	o, err = scanOutcome(tx.QueryRow(ctx, outcomeSQL, key))
	if err == nil && len(o.Streams) == 0 {
		err = cellatomic.SendLost()
	}
	return &o, err
}

// ApplyDelivery changes the steps of an event that a relay handles.
func (c *cell) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	steps, err := cellstate.DeliveredSteps(c, r)
	if err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	err = c.db.runTx(ctx, func(tx pgx.Tx) error {
		_, granted, err := c.granted(ctx, tx, r.GetSubscriber(), r.GetGrantId(), r.GetPosition())
		if err != nil {
			return cellstate.StaleSteps(err)
		}
		if err := granted.CheckSteps(r.GetPosition()); err != nil {
			return err
		}
		return c.db.applyState(ctx, tx, steps)
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.ApplyDeliveryResponse{}, nil
}

// granted reads what allows the holder of a grant to act on one of its events.
// The lock on the lane orders that with everything that ends the grant.
func (c *cell) granted(ctx context.Context, tx pgx.Tx, name, id, pos string) (j int32, out cellstate.Granted, err error) {
	var shard int16
	var after, end uint64
	var raw []byte
	out.Subscriber = name
	err = tx.QueryRow(ctx, `SELECT shard,paused,checkpoint,end_seq,catch_up,contract_id,pending_effects FROM urdr_grants`+currentGrant+` FOR UPDATE`, name, id).
		Scan(&shard, &out.Paused, &after, &end, &raw, &out.ContractID, &out.Effects)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	if err != nil {
		return 0, out, err
	}
	j = int32(shard)
	if raw != nil {
		if json.Unmarshal(raw, &out.CatchUp) != nil || out.CatchUp == nil {
			return 0, out, connect.NewError(connect.CodeDataLoss, "invalid grant")
		}
		after, end = 0, after
	}
	if out.Event, err = c.eventReader(ctx, tx, shard, after, end)(pos); err != nil {
		return 0, out, err
	}
	contract, failure := cellstate.ContractKey(name), cellstate.Settlement{Name: name, CatchUp: out.CatchUp}.Key()
	stored, err := readState(ctx, tx, 0, []string{contract})
	if err != nil {
		return 0, out, err
	}
	failures, err := readState(ctx, tx, j, []string{failure})
	if err != nil {
		return 0, out, err
	}
	out.Contract, out.Failure = stored[contract], failures[failure]
	return j, out, nil
}

// ReconcileEffect records what the destination of a send decided while its
// subscriber is paused or frozen. The lock on the lane orders that with a resume.
func (c *cell) ReconcileEffect(ctx context.Context, r *v.ReconcileEffectRequest) (*v.ReconcileEffectResponse, error) {
	if err := cellstate.CheckReconcile(r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	name, send := r.GetSubscriber(), r.GetSend()
	j, err := c.ShardOf(send.GetPosition())
	if err != nil {
		return nil, err
	}
	key, marker := cellstate.EffectKey(send), cellstate.SendMarker(send)
	var result *v.ReconcileEffectResponse
	err = c.db.runTx(ctx, func(tx pgx.Tx) error {
		var lane cellstate.StoppedLane
		err := tx.QueryRow(ctx, `SELECT paused OR frozen,coalesce(grant_id IS NOT NULL AND expires_at>clock_timestamp(),false),epoch,pending_effects
 FROM urdr_grants WHERE name=$1 AND shard=$2 FOR UPDATE`, name, j).Scan(&lane.Stopped, &lane.Granted, &lane.Generation, &lane.Effects)
		if errors.Is(err, pgx.ErrNoRows) {
			return cellstate.NoLane(name)
		}
		if err != nil {
			return err
		}
		entries, err := readState(ctx, tx, int32(j), []string{key, marker})
		if err != nil {
			return err
		}
		lane.Record, lane.Marker = entries[key], entries[marker]
		out, change, err := lane.Reconcile(j, r)
		result = out
		if err != nil || change == nil {
			return err
		}
		if _, err := tx.Exec(ctx, `WITH lane AS (
 UPDATE urdr_grants SET pending_effects=$5 WHERE name=$6 AND shard=$1),
 clear AS (DELETE FROM urdr_cell_state WHERE shard=$1 AND key=$7)
 UPDATE urdr_cell_state SET version=$3,value=$4 WHERE shard=$1 AND key=$2`,
			j, key, change.Record.GetVersion(), change.Record.GetValue(), change.Effects, name, marker); err != nil {
			return err
		}
		return c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: change.Audit}.Build())
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return result, nil
}
