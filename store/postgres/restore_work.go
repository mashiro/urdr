package postgres

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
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
	}, Holders: func(id string) (names []string, err error) {
		err = tx.QueryRow(ctx, `SELECT ARRAY(SELECT subscriber FROM urdr_processors WHERE processing_id=$1
 UNION SELECT subscriber FROM urdr_former_processors WHERE processing_id=$1 ORDER BY 1)`, id).Scan(&names)
		return names, err
	}, Progress: func(name, position string) (bool, bool, error) {
		k, err := b.eventKey(position)
		if err != nil {
			return false, false, err
		}
		return progress(ctx, tx, name, k)
	}}
}

// progress tells whether a subscriber has lanes, and whether it will not get an
// event any more. The purge judges the same way (expiredEffectsSQL).
func progress(ctx context.Context, tx pgx.Tx, name string, k eventKey) (inCell, passed bool, err error) {
	var rec v.ClusterRecord_builder
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM urdr_grants WHERE name=$1), coalesce(g.checkpoint,0)>=$3,
 coalesce(e.stream_type,''), coalesce(e.stream_id,''), coalesce(e.version,0)
 FROM (SELECT) one LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=$2
 LEFT JOIN urdr_events e ON e.shard=$2 AND e.seq=$3 AND g.parked>0`, name, k.shard, int64(k.seq)).
		Scan(&inCell, &passed, &rec.StreamType, &rec.StreamId, &rec.Version)
	if err != nil || !passed || rec.Version == 0 {
		return inCell, passed, err
	}
	key := cellstate.ParkedKey(name, store.StreamRef{Type: rec.StreamType, ID: rec.StreamId})
	parked, err := readParked(ctx, tx, []int32{int32(k.shard)}, []string{key})
	return inCell, !parked[key].Unread(rec.Build()), err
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
			expires := r.db.now()
			if change.Waits {
				expires = time.Time{}
				id, epoch := change.Sent.GetEffect().GetProcessingId(), b.tokens.Epoch()
				key := decisionKey(cellatomic.Home(change.Sent, store.StreamRef{}), change.Sent.GetCommandId(), false)
				if _, err := tx.Exec(ctx, `WITH g AS (INSERT INTO urdr_waiting_groups(processing_id,epoch,holders) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING)
 INSERT INTO urdr_waiting_sends(processing_id,epoch,key) VALUES ($1,$2,$4)`, id, epoch, append([]string{}, change.Holders...), key); err != nil {
					return err
				}
			}
			if decided, err := b.begin(ctx, tx, r.db, change.Sent, expires, true); err != nil || decided != nil {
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
