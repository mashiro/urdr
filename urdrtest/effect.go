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
	k, ok := c.grants[r.GetGrantId()]
	l := c.lanes[k]
	if !ok || k.subscriber != r.GetSubscriber() || l == nil || l.paused || l.active == nil || l.active.id != r.GetGrantId() || !time.Now().Before(l.active.expires) {
		return nil, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	after, end := l.ack, l.active.end
	if l.active.catchUp != nil {
		after, end = 0, l.ack
	}
	event, err := c.reader(k.shard, after, end)(cellstate.ActionPosition(r))
	if err != nil {
		return nil, err
	}
	contract := c.state[0][cellstate.ContractKey(k.subscriber)]
	if err := cellstate.EffectOwner(r, l.contract, contract, event, l.active.catchUp); err != nil {
		return nil, err
	}
	key := cellstate.ActionKey(r)
	failure := cellstate.Settlement{Name: k.subscriber, CatchUp: l.active.catchUp}.Key()
	if err := cellstate.CheckEffectDelivery(r, c.state[int32(k.shard)][failure]); err != nil {
		return nil, err
	}
	out, next, err := cellstate.RecordEffect(c.state[int32(k.shard)][key], r)
	if next != nil && r.HasStep() {
		if c.state[int32(k.shard)] == nil {
			c.state[int32(k.shard)] = map[string]*v.StateEntry{}
		}
		c.state[int32(k.shard)][key] = next
		return out, nil
	}
	if next != nil {
		pending, err := l.Effects.After(event, out)
		if err != nil {
			return nil, err
		}
		l.Effects = pending
		if c.state[int32(k.shard)] == nil {
			c.state[int32(k.shard)] = map[string]*v.StateEntry{}
		}
		c.state[int32(k.shard)][key] = next
		marker, entry := cellstate.Outstanding(r.GetSubscriber(), out.GetRecord())
		if entry == nil {
			delete(c.state[int32(k.shard)], marker)
		} else {
			c.state[int32(k.shard)][marker] = entry
		}
	}
	return out, err
}
