package postgres

import (
	"cmp"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/recovery"
)

func workState(ctx context.Context, tx pgx.Tx) cellstate.WorkState {
	return func(j int, key string) (*v.StateEntry, error) {
		entries, err := readState(ctx, tx, int32(j), []string{key})
		return entries[key], err
	}
}

func isolatedWork(ctx context.Context, tx pgx.Tx, b *binding) cellstate.IsolatedWork {
	return cellstate.IsolatedWork{Log: b.Log, State: workState(ctx, tx), Owner: (&emissionTx{ctx: ctx, tx: tx}).Owner, Event: func(position string) (int, string, error) {
		k, err := b.eventKey(position)
		if err != nil {
			return 0, "", err
		}
		var typ string
		err = tx.QueryRow(ctx, "SELECT stream_type FROM urdr_events WHERE shard=$1 AND seq=$2", k.shard, int64(k.seq)).Scan(&typ)
		if errors.Is(err, pgx.ErrNoRows) {
			return int(k.shard), "", nil
		}
		return int(k.shard), typ, err
	}}
}

func (r recoveryStorage) CheckWork(ctx context.Context, w recovery.ActionWork) (gap recovery.WorkGap, err error) {
	err = pgx.BeginTxFunc(ctx, r.db.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		b, meta, err := r.identity(ctx, tx)
		if err != nil {
			return err
		}
		if meta["isolated"] == "" {
			return restore.NotIsolated()
		}
		gap, err = isolatedWork(ctx, tx, b).CheckWork(w)
		return err
	})
	return gap, err
}

func (r recoveryStorage) RestorePage(ctx context.Context, page recovery.WorkPage) error {
	return r.tx(ctx, func(tx pgx.Tx) error {
		b, meta, err := r.identity(ctx, tx)
		if err != nil {
			return err
		}
		if meta["isolated"] == "" {
			return restore.NotIsolated()
		}
		change, err := isolatedWork(ctx, tx, b).RepairWork(page)
		if err != nil || change == nil {
			return err
		}
		j := change.Shard
		if change.Resolve {
			w := page.Entry()
			var pending cellstate.PendingEffects
			if err := tx.QueryRow(ctx, "SELECT pending_effects FROM urdr_grants WHERE shard=$1 AND name=$2", j, w.Subscriber).Scan(&pending); err != nil {
				return err
			}
			pending, err = change.ResolvePending(pending, w.Position())
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "UPDATE urdr_grants SET pending_effects=$3 WHERE shard=$1 AND name=$2", j, w.Subscriber, pending); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "DELETE FROM urdr_cell_state WHERE shard=$1 AND key=$2", j, cellstate.SendMarker(w.Effect.GetSend())); err != nil {
				return err
			}
		}
		put := func(j int, e *v.StateEntry) error {
			_, err := tx.Exec(ctx, `INSERT INTO urdr_cell_state(shard,key,version,value) VALUES ($1,$2,$3,$4)
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version,value=excluded.value`, j, e.GetKey(), e.GetVersion(), e.GetValue())
			return err
		}
		if change.Sent != nil {
			if decided, err := b.begin(ctx, tx, r.db, change.Sent); err != nil || decided != nil {
				return cmp.Or(err, cellstate.WorkConflict())
			}
		}
		if change.Record != nil {
			if err := put(j, change.Record); err != nil {
				return err
			}
		}
		return put(0, change.Progress)
	})
}
