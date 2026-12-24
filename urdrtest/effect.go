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
	shard, paused, granted, err := c.granted(r.GetSubscriber(), r.GetGrantId(), r.GetSend().GetPosition())
	if err != nil {
		return nil, err
	}
	if paused {
		return nil, staleGrant()
	}
	if err := granted.CheckEffect(r); err != nil {
		return nil, err
	}
	key := cellstate.EffectKey(r.GetSend())
	out, next, err := cellstate.RecordEffect(c.state[shard][key], r)
	if next != nil {
		if c.state[shard] == nil {
			c.state[shard] = map[string]*v.StateEntry{}
		}
		c.state[shard][key] = next
	}
	return out, err
}

func staleGrant() error { return connect.NewError(connect.CodeAborted, "stale or expired grant") }

// granted reads what allows the holder of a grant to act on one of its events.
func (c *Cluster) granted(name, id, pos string) (j int32, paused bool, out cellstate.Granted, err error) {
	k, ok := c.grants[id]
	l := c.lanes[k]
	if !ok || k.subscriber != name || l == nil || l.active == nil || l.active.id != id || !time.Now().Before(l.active.expires) {
		return 0, false, out, staleGrant()
	}
	after, end := l.ack, l.active.end
	if l.active.catchUp != nil {
		after, end = 0, l.ack
	}
	j = int32(k.shard)
	out = cellstate.Granted{
		Subscriber: name, ContractID: l.contract, Contract: c.state[0][cellstate.ContractKey(name)],
		Failure: c.state[j][cellstate.FailureKey(name, l.active.catchUp)], CatchUp: l.active.catchUp,
	}
	out.Event, err = c.reader(k.shard, after, end)(pos)
	return j, l.paused, out, err
}
