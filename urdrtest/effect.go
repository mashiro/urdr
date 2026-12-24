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
	k, l, event, err := c.delivered(r.GetSubscriber(), r.GetGrantId(), r.GetSend().GetPosition())
	if err != nil {
		return nil, err
	}
	if l == nil || l.paused {
		return nil, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	contract := c.state[0][cellstate.ContractKey(k.subscriber)]
	if err := cellstate.EffectOwner(r, l.contract, contract, event, l.active.catchUp); err != nil {
		return nil, err
	}
	key := cellstate.EffectKey(r.GetSend())
	state := c.state[int32(k.shard)]
	out, writes, err := cellstate.RecordEffect(state[key], r)
	if len(writes) > 0 && state == nil {
		state = map[string]*v.StateEntry{}
		c.state[int32(k.shard)] = state
	}
	for _, w := range writes {
		if state[w.Key] = w.Next; w.Next == nil {
			delete(state, w.Key)
		}
	}
	return out, err
}

// delivered returns the lane of a grant and its event at a position. The lane
// is nil when the grant is not valid any more, and the event when it is deleted.
func (c *Cluster) delivered(name, grant, position string) (laneKey, *testLane, *v.ClusterRecord, error) {
	k, ok := c.grants[grant]
	l := c.lanes[k]
	if !ok || k.subscriber != name || l == nil || l.active == nil || l.active.id != grant || !time.Now().Before(l.active.expires) {
		return laneKey{}, nil, nil, nil
	}
	after, end := l.ack, l.active.end
	if l.active.catchUp != nil {
		after, end = 0, l.ack
	}
	event, err := c.reader(k.shard, after, end)(position)
	return k, l, event, err
}

// ApplyDelivery changes state under the grant that delivered an event.
func (c *Cluster) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellstate.CheckWork(c, r); err != nil {
		return nil, err
	}
	w := r.GetWork()
	if err := emission.CheckState(c.Epoch(), w); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	k, l, event, err := c.delivered(w.GetSubscriber(), w.GetGrantId(), w.GetPosition())
	if err != nil {
		return nil, err
	}
	if l == nil {
		return nil, cellstate.StaleWork()
	}
	catch := l.active.catchUp
	failure := c.state[int32(k.shard)][cellstate.WorkFailure(k.subscriber, catch)]
	if err := cellstate.WorkOwner(w, l.contract, c.state[0][cellstate.ContractKey(k.subscriber)], failure, event, catch); err != nil {
		return nil, err
	}
	if _, err := c.applyState(cellstate.Changes(r)); err != nil {
		return nil, err
	}
	return &v.ApplyDeliveryResponse{}, nil
}
