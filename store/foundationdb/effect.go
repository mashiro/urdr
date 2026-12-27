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
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.RecordEffectResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), r); err != nil {
			return nil, err
		}
		j, granted, err := g.granted(tx, r.GetSubscriber(), r.GetGrantId(), r.GetStep().GetPosition())
		if err != nil {
			return nil, err
		}
		if err := granted.CheckEffect(r); err != nil {
			return nil, err
		}
		key := cellstate.ActionKey(r)
		entries, err := g.readState(tx, j, []string{key})
		if err != nil {
			return nil, err
		}
		out, next, err := cellstate.RecordEffect(entries[0], r)
		if err != nil || next == nil {
			return out, err
		}
		return out, g.writeState(tx, j, key, entries[0], next)
	})
}

// ApplyDelivery changes the steps of an event that a relay handles.
func (g *gateway) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	steps, err := cellstate.DeliveredSteps(g.log, r)
	if err != nil {
		return nil, err
	}
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.ApplyDeliveryResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), r); err != nil {
			return nil, err
		}
		_, granted, err := g.granted(tx, r.GetSubscriber(), r.GetGrantId(), r.GetPosition())
		if err != nil {
			return nil, cellstate.StaleSteps(err)
		}
		if err := granted.CheckSteps(r.GetPosition()); err != nil {
			return nil, err
		}
		if _, err := g.applyState(tx, steps); err != nil {
			return nil, err
		}
		return &v.ApplyDeliveryResponse{}, nil
	})
}

// granted reads what allows the holder of a grant to act on one of its events.
// It conflicts with everything that ends the grant.
func (g *gateway) granted(tx fdb.Transaction, name, id, pos string) (j int, out cellstate.Granted, err error) {
	var ticket grantToken
	if json.Unmarshal([]byte(id), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return 0, out, invalid()
	}
	j = ticket.Shard
	current := tx.Get(g.key(j, "lane", name))
	if err := g.checkRunning(tx, j)(); err != nil {
		return 0, out, err
	}
	if err := g.audited(tx); err != nil {
		return 0, out, err
	}
	l, err := readLane(current.MustGet())
	if err != nil {
		return 0, out, err
	}
	if l.Halted {
		return 0, out, errLaneHalted
	}
	if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || id != string(encode(l.Active.grantToken)) || !g.clockNow().Add(skew).Before(l.Active.Expires) {
		return 0, out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
		return 0, out, gap()
	}
	after, end := ticket.Start, ticket.Stop
	if ticket.Retry {
		after, end = "", l.Position
	}
	out = cellstate.Granted{Subscriber: name, ContractID: l.ContractID, Paused: l.Paused, CatchUps: l.Active.CatchUps}
	if out.Event, err = g.grantReader(tx, j, nil, after, end)(pos); err != nil {
		return 0, out, err
	}
	contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
	if err != nil {
		return 0, out, err
	}
	failure, err := g.readState(tx, j, []string{cellstate.FailureKey(name, out.CatchUps, out.Event)})
	if err != nil {
		return 0, out, err
	}
	out.Contract, out.Failure = contract[0], failure[0]
	return j, out, nil
}
