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
	if len(l.active.catchUps) > 0 {
		after, end = 0, l.ack
	}
	j = int32(k.shard)
	out = cellstate.Granted{
		Subscriber: name, ContractID: l.contract, Contract: c.state[0][cellstate.ContractKey(name)], Paused: l.paused, Effects: l.Effects,
		CatchUps: l.active.catchUps,
	}
	out.Event, err = c.reader(k.shard, after, end)(pos)
	out.Failure = c.state[j][cellstate.FailureKey(name, out.CatchUps, out.Event)]
	return j, out, err
}
