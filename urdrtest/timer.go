package urdrtest

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// ChangeTimer checks the grant of a reaction and writes its timer together.
func (c *Cluster) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellstate.CheckTimer(r); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	j := cellstate.TimerShard(c.shards, r.GetTimer())
	t := cellstate.TimerTx{Source: c.source, Epoch: c.Epoch(), Shard: j, Now: time.Now(), Read: func(keys ...string) ([]*v.StateEntry, error) {
		return cellstate.Entries(keys, c.state[int32(j)]), nil
	}}
	if change := r.GetReaction(); change != nil {
		granted, err := c.granted(change.GetSubscriber(), change.GetGrantId(), change.GetPosition())
		if err != nil {
			return nil, err
		}
		if t.Cause, err = granted.TimerCause(r.GetTimer(), change); err != nil {
			return nil, err
		}
	}
	return t.Apply(r, func(w *v.ApplyStateRequest) error {
		_, err := c.applyState(w)
		return err
	})
}

// granted reads what allows the holder of a grant to act on one of its events.
func (c *Cluster) granted(name, id, pos string) (out cellstate.Granted, err error) {
	k, ok := c.grants[id]
	l := c.lanes[k]
	if !ok || k.subscriber != name || l == nil || l.active == nil || l.active.id != id || !time.Now().Before(l.active.expires) {
		return out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	after, end := l.ack, l.active.end
	if len(l.active.catchUps) > 0 {
		after, end = 0, l.ack
	}
	out = cellstate.Granted{
		Subscriber: name, ContractID: l.contract, Contract: c.state[0][cellstate.ContractKey(name)],
		CatchUps: l.active.catchUps,
	}
	out.Event, err = c.reader(k.shard, after, end)(pos)
	out.Failure = c.state[int32(k.shard)][cellstate.FailureKey(name, out.CatchUps, out.Event)]
	return out, err
}
