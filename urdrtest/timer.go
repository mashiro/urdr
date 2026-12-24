package urdrtest

import (
	"context"
	"time"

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
		_, _, granted, err := c.granted(change.GetSubscriber(), change.GetGrantId(), change.GetPosition())
		if err != nil {
			return nil, err
		}
		if t.Cause, err = granted.TimerCause(r.GetTimer(), change); err != nil {
			return nil, err
		}
	}
	out, changes, err := t.Change(r)
	if err != nil || len(changes) == 0 {
		return out, err
	}
	_, err = c.applyState(v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
	return out, err
}
