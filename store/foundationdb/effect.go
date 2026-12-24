package foundationdb

import (
	"context"
	"encoding/json"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

func (g *gateway) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if err := cellstate.CheckEffect(r); err != nil {
		return nil, err
	}
	ticket, err := g.ticket(r.GetGrantId())
	if err != nil {
		return nil, err
	}
	j, name := ticket.Shard, r.GetSubscriber()
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.RecordEffectResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), r); err != nil {
			return nil, err
		}
		l, event, err := g.delivered(tx, name, ticket, r.GetGrantId(), r.GetSend().GetPosition())
		if err != nil {
			return nil, err
		}
		if l == nil || l.Paused {
			return nil, connect.NewError(connect.CodeAborted, "stale or expired grant")
		}
		contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
		if err != nil {
			return nil, err
		}
		if err := cellstate.EffectOwner(r, l.ContractID, contract[0], event, ticket.CatchUp); err != nil {
			return nil, err
		}
		key := cellstate.EffectKey(r.GetSend())
		entries, err := g.readState(tx, j, []string{key})
		if err != nil {
			return nil, err
		}
		out, writes, err := cellstate.RecordEffect(entries[0], r)
		if err != nil {
			return nil, err
		}
		for _, w := range writes {
			if err := g.writeState(tx, j, w.Key, w.Old, w.Next); err != nil {
				return nil, err
			}
		}
		return out, nil
	})
}

func (g *gateway) ticket(id string) (grantToken, error) {
	var t grantToken
	if len(id) > 8192 || json.Unmarshal([]byte(id), &t) != nil || t.Shard < 0 || t.Shard >= g.shards {
		return t, invalid()
	}
	return t, nil
}

// delivered reads the lane of a grant and its event at a position. A change of
// the lane before the commit conflicts. The lane is nil when the grant is not
// valid any more, and the event when it is deleted.
func (g *gateway) delivered(tx fdb.Transaction, name string, t grantToken, id, position string) (*lane, *v.ClusterRecord, error) {
	current := tx.Get(g.key(t.Shard, "lane", name))
	if err := g.checkRunning(tx, t.Shard)(); err != nil {
		return nil, nil, err
	}
	if err := g.audited(tx); err != nil {
		return nil, nil, err
	}
	l, err := readLane(current.MustGet())
	if err != nil {
		return nil, nil, err
	}
	if l.Halted {
		return nil, nil, errLaneHalted
	}
	if l.Active == nil || t.Source != g.source || t.Subscriber != name || t.Generation != l.Generation || t.After != l.Checkpoint || id != string(encode(l.Active.grantToken)) || !g.clockNow().Add(skew).Before(l.Active.Expires) {
		return nil, nil, nil
	}
	if !g.validLane(l, t.End) || t.Start != l.Position {
		return nil, nil, gap()
	}
	after, end := t.Start, t.Stop
	if t.CatchUp != nil {
		after, end = "", l.Position
	}
	event, err := g.grantReader(tx, t.Shard, nil, after, end)(position)
	return &l, event, err
}

// ApplyDelivery changes state under the grant that delivered an event.
func (g *gateway) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	if err := cellstate.CheckWork(g.log, r); err != nil {
		return nil, err
	}
	w := r.GetWork()
	ticket, err := g.ticket(w.GetGrantId())
	if err != nil {
		return nil, err
	}
	name := w.GetSubscriber()
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.ApplyDeliveryResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), w); err != nil {
			return nil, err
		}
		l, event, err := g.delivered(tx, name, ticket, w.GetGrantId(), w.GetPosition())
		if err != nil {
			return nil, err
		}
		if l == nil {
			return nil, cellstate.StaleWork()
		}
		contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
		if err != nil {
			return nil, err
		}
		failure, err := g.readState(tx, ticket.Shard, []string{cellstate.WorkFailure(name, ticket.CatchUp)})
		if err != nil {
			return nil, err
		}
		if err := cellstate.WorkOwner(w, l.ContractID, contract[0], failure[0], event, ticket.CatchUp); err != nil {
			return nil, err
		}
		if _, err := g.applyState(tx, cellstate.Changes(r)); err != nil {
			return nil, err
		}
		return &v.ApplyDeliveryResponse{}, nil
	})
}
