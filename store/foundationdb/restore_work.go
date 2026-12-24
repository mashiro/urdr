package foundationdb

import (
	"context"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/recovery"
)

func (g *gateway) workState(tx fdb.ReadTransaction) cellstate.WorkState {
	return func(j int, key string) (*v.StateEntry, error) {
		entries, err := g.readState(tx, j, []string{key})
		if err != nil {
			return nil, err
		}
		return entries[0], nil
	}
}

func (r recoveryStorage) RestorePage(ctx context.Context, page recovery.WorkPage) error {
	g, b, err := r.bind(ctx)
	if err != nil {
		return err
	}
	if b.id.state != domainIsolated {
		return restore.NotIsolated()
	}
	_, err = mutate(ctx, g, func(tx fdb.Transaction) (*struct{}, error) {
		now, err := g.identity(tx)
		if err != nil {
			return nil, err
		}
		if now.id.state != domainIsolated || now.id.epoch != b.id.epoch {
			return nil, restore.NotIsolated()
		}
		get := g.workState(tx)
		change, err := cellstate.RepairWork(page, g.source, b.id.epoch, get, (&emissionTx{g: g, tx: tx}).Owner, func(pos string) (int, string, error) {
			j, stamp, err := g.place(pos)
			if err != nil {
				return 0, "", err
			}
			key := g.key(j, "log", stamp)
			raw := tx.Get(key).MustGet()
			if raw == nil {
				return 0, "", connect.NewError(connect.CodeDataLoss, "missing event for Action work")
			}
			rec := new(v.ClusterRecord)
			if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: key, Value: raw}, rec); err != nil {
				return 0, "", err
			}
			if !rec.HasEvent() || string(tx.Get(g.streamKey("head", streamRef(rec))).MustGet()) == deletedHead {
				return j, "", nil
			}
			return j, rec.GetStreamType(), nil
		})
		if err != nil || change == nil {
			return &struct{}{}, err
		}
		put := func(j int, key string, entry *v.StateEntry) error {
			prior, err := get(j, key)
			if err != nil {
				return err
			}
			return g.writeState(tx, j, key, prior, entry)
		}
		j := change.Shard
		if change.Resolve {
			w := page.Entry()
			key := g.key(j, "lane", w.Subscriber)
			raw := tx.Get(key).MustGet()
			if raw == nil {
				return nil, cellstate.NoLane(w.Subscriber)
			}
			l, err := readLane(raw)
			if err != nil {
				return nil, err
			}
			if l.Halted {
				return nil, errLaneHalted
			}
			l.Effects, err = change.ResolvePending(l.Effects, w.Position())
			if err != nil {
				return nil, err
			}
			tx.Set(key, encodeLane(l))
			if err := put(j, cellstate.SendMarker(w.Effect.GetSend()), nil); err != nil {
				return nil, err
			}
		}
		if change.Record != nil {
			if err := put(j, change.Record.GetKey(), change.Record); err != nil {
				return nil, err
			}
		}
		return &struct{}{}, put(0, change.Progress.GetKey(), change.Progress)
	})
	return err
}
