package postgres

import (
	"context"
	"errors"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

func (c *cell) RecordFixedSends(ctx context.Context, r *v.RecordFixedSendsRequest) (*v.RecordFixedSendsResponse, error) {
	if err := cellstate.CheckFixedSends(r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		j, err := c.checkFixed(ctx, tx, r)
		if err != nil {
			return err
		}
		current, err := readState(ctx, tx, j, cellstate.FixedKeys(r))
		if err != nil {
			return err
		}
		entries, err := cellstate.RecordFixedSends(int(j), current, r)
		if err != nil {
			return err
		}
		batch := new(pgx.Batch)
		for _, e := range entries {
			batch.Queue(`INSERT INTO urdr_cell_state(shard,key,version,value) VALUES($1,$2,$3,$4)`, j, e.GetKey(), e.GetVersion(), e.GetValue())
		}
		return tx.SendBatch(ctx, batch).Close()
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.RecordFixedSendsResponse{}, nil
}

// former returns the last event of a shard that a restore kept, or 0. Workers of
// the lost time can have got everything up to there, so no lane that started
// was delivered less.
func (c *cell) former(shard int) (uint64, error) { return sequence(c.FormerEnd(shard)) }

// checkFixed returns the shard of the event if the caller may report its sends.
// It holds the lane, so no grant, skip or other report can interleave.
func (c *cell) checkFixed(ctx context.Context, tx pgx.Tx, r *v.RecordFixedSendsRequest) (int32, error) {
	name, pos := r.GetSubscriber(), r.GetPosition()
	if r.HasGrantId() {
		j, granted, err := c.granted(ctx, tx, name, r.GetGrantId(), pos)
		if err != nil {
			return 0, err
		}
		return j, granted.CheckFixed(r)
	}
	at, err := c.eventKey(pos)
	if err != nil {
		return 0, err
	}
	former, err := c.former(int(at.shard))
	if err != nil {
		return 0, err
	}
	seen := cellstate.Reconciled{Granted: cellstate.Granted{Subscriber: name}, Restored: c.Restored()}
	var checkpoint, delivered uint64
	err = tx.QueryRow(ctx, `SELECT contract_id,checkpoint,greatest(checkpoint,delivered_seq,$3),grant_id IS NOT NULL AND expires_at>clock_timestamp()
 FROM urdr_grants WHERE name=$1 AND shard=$2 AND NOT unstarted FOR UPDATE`, name, at.shard, int64(former)).Scan(&seen.ContractID, &checkpoint, &delivered, &seen.Busy)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the subscriber has not started")
	}
	if err != nil {
		return 0, err
	}
	if at.seq > delivered {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the event was never delivered")
	}
	if seen.Event, err = c.eventReader(ctx, tx, at.shard, 0, delivered)(pos); err != nil {
		return 0, err
	}
	seen.Passed = at.seq <= checkpoint
	keys := cellstate.SubscriberKeys(name)
	control, err := readState(ctx, tx, 0, keys)
	if err != nil {
		return 0, err
	}
	for _, key := range keys {
		seen.Control = append(seen.Control, control[key])
	}
	key := cellstate.ParkedKey(name, store.StreamRef{Type: seen.Event.GetStreamType(), ID: seen.Event.GetStreamId()})
	parked, err := readState(ctx, tx, int32(at.shard), []string{key})
	if err != nil {
		return 0, err
	}
	seen.Parked = parked[key]
	return int32(at.shard), seen.CheckOperator(r)
}

func (c *cell) ReadDelivered(ctx context.Context, r *v.ReadDeliveredRequest) (*v.ReadDeliveredResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	if err := cellstate.Validate(c.Shards(), r.GetShard()); err != nil {
		return nil, err
	}
	former, err := c.former(int(r.GetShard()))
	if err != nil {
		return nil, err
	}
	var after, end uint64
	err = c.db.pool.QueryRow(ctx, `SELECT coalesce(max(checkpoint),0),coalesce(max(greatest(checkpoint,delivered_seq,$3)),0) FROM urdr_grants WHERE name=$1 AND shard=$2 AND NOT unstarted AND `+c.db.inEpoch(), r.GetSubscriber(), r.GetShard(), int64(former)).Scan(&after, &end)
	if err != nil {
		return nil, storageError(err)
	}
	at := func(seq uint64) string {
		if seq == 0 {
			return ""
		}
		return c.at(int16(r.GetShard()), seq)
	}
	return v.ReadDeliveredResponse_builder{AfterPosition: at(after), EndPosition: at(end)}.Build(), nil
}

// checkSettled refuses to give up the events unless each has these entries.
func checkSettled(ctx context.Context, tx pgx.Tx, j int32, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	var stored int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM urdr_cell_state WHERE shard=$1 AND key=ANY($2::text[])`, j, keys).Scan(&stored); err != nil {
		return err
	}
	if stored != len(keys) {
		return cellstate.Unsettled()
	}
	return nil
}

// checkUnsent refuses to delete events that a lane was given and has not
// passed, while the outcome of their fixed sends may be unknown.
func (c *cell) checkUnsent(ctx context.Context, tx pgx.Tx, name string, j int16, ref store.StreamRef, parked *v.StateEntry) error {
	key := cellstate.ContractKey(name)
	stored, err := readState(ctx, tx, 0, []string{key})
	if err != nil {
		return err
	}
	contract, err := cellstate.FixedContract(name, stored[key], ref.Type)
	if err != nil || contract == nil {
		return err
	}
	var next *int64
	if parked != nil {
		parks, err := cellstate.ReadParks([]*v.StateEntry{parked})
		if err != nil {
			return err
		}
		next = new(int64(parks.Next(ref)))
	}
	former, err := c.former(int(j))
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT e.seq,e.event_case FROM urdr_grants g JOIN urdr_events e ON e.shard=g.shard
 AND e.seq<=greatest(g.checkpoint,g.delivered_seq,$7) AND (e.seq>g.checkpoint OR e.version>=$5)
 WHERE g.name=$1 AND g.shard=$2 AND e.stream_type=$3 AND e.stream_id=$4 LIMIT $6`, name, j, ref.Type, ref.ID, next, cellstate.MaxUnsettled+1, int64(former))
	if err != nil {
		return err
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (e cellstate.EventRef, err error) {
		var seq uint64
		err = row.Scan(&seq, &e.Case)
		e.Position = c.at(j, seq)
		return e, err
	})
	if err != nil {
		return err
	}
	keys, err := cellstate.Settlements(contract, ref, events)
	if err != nil {
		return err
	}
	return checkSettled(ctx, tx, int32(j), keys)
}
