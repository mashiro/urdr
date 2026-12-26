package foundationdb

import (
	"cmp"
	"context"
	"encoding/json"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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
		j, l, granted, err := g.granted(tx, r.GetSubscriber(), r.GetGrantId(), cellstate.ActionPosition(r))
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
		if begins := cellstate.Begins(entries[0], r); begins != nil {
			end, err := cellatomic.OutcomeExpiry(begins, g.clockNow(), g.outcomeRetention)
			if err != nil {
				return nil, err
			}
			if decided, err := g.begin(tx, begins, unixCeil(end), false); err != nil || decided != nil {
				return v.RecordEffectResponse_builder{Decided: decided}.Build(), err
			}
		}
		out, next, err := cellstate.RecordEffect(entries[0], r)
		if err != nil || next == nil {
			return out, err
		}
		if r.HasStep() {
			return out, g.writeState(tx, j, key, entries[0], next)
		}
		l.Effects, err = l.Effects.After(granted.Event, out)
		if err != nil {
			return nil, err
		}
		// A deletion reads a snapshot of the lanes. Only a new obligation
		// on its particular stream can turn an allowed deletion into a refusal.
		if out.GetStarted() && out.GetRecord().GetAttempt() == 1 {
			if err := tx.AddWriteConflictKey(g.streamKey("pending", streamRef(granted.Event))); err != nil {
				return nil, err
			}
		}
		tx.Set(g.key(j, "lane", granted.Subscriber), encodeLane(l))
		marker, entry := cellstate.Outstanding(granted.Subscriber, out.GetRecord())
		if err := g.writeState(tx, j, marker, nil, entry); err != nil {
			return nil, err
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
		_, _, granted, err := g.granted(tx, r.GetSubscriber(), r.GetGrantId(), r.GetPosition())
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
func (g *gateway) granted(tx fdb.Transaction, name, id, pos string) (j int, l lane, out cellstate.Granted, err error) {
	var ticket grantToken
	if json.Unmarshal([]byte(id), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return 0, l, out, invalid()
	}
	j = ticket.Shard
	current := tx.Get(g.key(j, "lane", name))
	if err := g.checkRunning(tx, j)(); err != nil {
		return 0, l, out, err
	}
	if err := g.audited(tx); err != nil {
		return 0, l, out, err
	}
	if l, err = readLane(current.MustGet()); err != nil {
		return 0, l, out, err
	}
	if l.Halted {
		return 0, l, out, errLaneHalted
	}
	if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || id != string(encode(l.Active.grantToken)) || !g.clockNow().Add(skew).Before(l.Active.Expires) {
		return 0, l, out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
		return 0, l, out, gap()
	}
	after, end := ticket.Start, ticket.Stop
	if ticket.CatchUp != nil {
		after, end = "", l.Position
	}
	out = cellstate.Granted{Subscriber: name, ContractID: l.ContractID, Paused: l.Paused, Effects: l.Effects, CatchUp: ticket.CatchUp}
	if out.Event, err = g.grantReader(tx, j, nil, after, end)(pos); err != nil {
		return 0, l, out, err
	}
	contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
	if err != nil {
		return 0, l, out, err
	}
	failure, err := g.readState(tx, j, []string{cellstate.Settlement{Name: name, CatchUp: ticket.CatchUp}.Key()})
	if err != nil {
		return 0, l, out, err
	}
	out.Contract, out.Failure = contract[0], failure[0]
	return j, l, out, nil
}

// ReconcileEffect records what the destination of a send decided while its
// subscriber is paused or frozen. Reading the lane conflicts with a resume.
func (g *gateway) ReconcileEffect(ctx context.Context, r *v.ReconcileEffectRequest) (*v.ReconcileEffectResponse, error) {
	if err := cellstate.CheckReconcile(r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(g.log.Epoch(), r); err != nil {
		return nil, err
	}
	name, send := r.GetSubscriber(), r.GetSend()
	j, err := g.log.ShardOf(send.GetPosition())
	if err != nil {
		return nil, err
	}
	key, marker := cellstate.EffectKey(send), cellstate.SendMarker(send)
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.ReconcileEffectResponse, error) {
		running, current := g.checkRunning(tx, j), tx.Get(g.key(j, "lane", name))
		entries, err := g.readState(tx, j, []string{key, marker})
		if e := cmp.Or(running(), err); e != nil {
			return nil, e
		}
		raw := current.MustGet()
		if raw == nil {
			return nil, cellstate.NoLane(name)
		}
		l, err := readLane(raw)
		if err != nil {
			return nil, err
		}
		if l.Halted {
			return nil, errLaneHalted
		}
		out, change, err := cellstate.StoppedLane{
			// The next grant waits as long for a clock that is behind.
			Stopped: l.Paused || l.Frozen, Granted: l.Active != nil && g.clockNow().Before(l.Active.Expires.Add(skew)),
			Generation: l.Epoch, Effects: l.Effects, Record: entries[0], Marker: entries[1],
		}.Reconcile(j, r)
		if err != nil || change == nil {
			return out, err
		}
		l.Effects = change.Effects
		tx.Set(g.key(j, "lane", name), encodeLane(l))
		if err := g.writeState(tx, j, key, entries[0], change.Record); err != nil {
			return nil, err
		}
		if err := g.writeState(tx, j, marker, entries[1], nil); err != nil {
			return nil, err
		}
		_, err = g.applyState(tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: change.Audit}.Build())
		return out, err
	})
}
