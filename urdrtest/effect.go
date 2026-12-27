package urdrtest

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// RecordEffect orders a tracked send with the grant that delivered its event.
func (c *Cluster) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellstate.CheckEffect(r); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	shard, granted, err := c.granted(r.GetSubscriber(), r.GetGrantId(), cellstate.ActionPosition(r))
	if err != nil {
		return nil, err
	}
	if err := granted.CheckEffect(r); err != nil {
		return nil, err
	}
	key := cellstate.ActionKey(r)
	begins := cellstate.Begins(c.state[shard][key], r)
	if begins != nil {
		if decided, err := c.decidedFor(begins); err != nil || decided != nil {
			return v.RecordEffectResponse_builder{Decided: decided}.Build(), err
		}
	}
	out, next, err := cellstate.RecordEffect(c.state[shard][key], r)
	if err != nil || next == nil {
		return out, err
	}
	if begins != nil {
		c.begin(begins)
	}
	if !r.HasStep() {
		pending, err := granted.Effects.After(granted.Event, out)
		if err != nil {
			return nil, err
		}
		c.lanes[c.grants[r.GetGrantId()]].Effects = pending
	}
	if c.state[shard] == nil {
		c.state[shard] = map[string]*v.StateEntry{}
	}
	c.state[shard][key] = next
	if r.HasStep() {
		return out, nil
	}
	marker, entry := cellstate.Outstanding(r.GetSubscriber(), out.GetRecord())
	if entry == nil {
		delete(c.state[shard], marker)
	} else {
		c.state[shard][marker] = entry
	}
	return out, nil
}

// ApplyDelivery changes the steps of an event that a relay handles.
func (c *Cluster) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	steps, err := cellstate.DeliveredSteps(c, r)
	if err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	_, granted, err := c.granted(r.GetSubscriber(), r.GetGrantId(), r.GetPosition())
	if err != nil {
		return nil, cellstate.StaleSteps(err)
	}
	if err := granted.CheckSteps(r.GetPosition()); err != nil {
		return nil, err
	}
	if _, err := c.applyState(steps); err != nil {
		return nil, err
	}
	return &v.ApplyDeliveryResponse{}, nil
}

// granted reads what allows the holder of a grant to act on one of its events.
func (c *Cluster) granted(name, id, pos string) (j int32, out cellstate.Granted, err error) {
	k, ok := c.grants[id]
	l := c.lanes[k]
	if !ok || k.subscriber != name || l == nil || l.active == nil || l.active.id != id || !time.Now().Before(l.active.expires) {
		return 0, out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	after, end := l.ack, l.active.end
	if l.active.catchUp != nil {
		after, end = 0, l.ack
	}
	j = int32(k.shard)
	out = cellstate.Granted{
		Subscriber: name, ContractID: l.contract, Contract: c.state[0][cellstate.ContractKey(name)], Paused: l.paused, Effects: l.Effects,
		Failure: c.state[j][cellstate.Settlement{Name: name, CatchUp: l.active.catchUp}.Key()], CatchUp: l.active.catchUp,
	}
	out.Event, err = c.reader(k.shard, after, end)(pos)
	return j, out, err
}

// ReconcileEffect records what the destination of a send decided while its
// subscriber is paused or frozen.
func (c *Cluster) ReconcileEffect(ctx context.Context, r *v.ReconcileEffectRequest) (*v.ReconcileEffectResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellstate.CheckReconcile(r); err != nil {
		return nil, err
	}
	name, send := r.GetSubscriber(), r.GetSend()
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	shard, err := c.ShardOf(send.GetPosition())
	if err != nil {
		return nil, err
	}
	j, l := int32(shard), c.lanes[laneKey{name, shard}]
	if l == nil {
		return nil, cellstate.NoLane(name)
	}
	key, marker := cellstate.EffectKey(send), cellstate.SendMarker(send)
	out, change, err := cellstate.StoppedLane{
		Stopped: l.paused || l.frozen, Granted: l.active != nil && time.Now().Before(l.active.expires),
		Generation: c.state[0][cellstate.GenerationKey(name)].GetVersion(), Effects: l.Effects,
		Record: c.state[j][key], Marker: c.state[j][marker],
	}.Reconcile(shard, r)
	if err != nil || change == nil {
		return out, err
	}
	if _, err := c.applyState(v.ApplyStateRequest_builder{Shard: j, Changes: change.Audit}.Build()); err != nil {
		return nil, err
	}
	l.Effects = change.Effects
	c.state[j][key] = change.Record
	delete(c.state[j], marker)
	return out, nil
}
