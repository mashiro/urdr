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
	t := cellstate.TimerTx{Source: c.source, Epoch: c.Epoch(), Shard: j, Shards: c.shards, Now: time.Now(), Mark: c.mark, Read: func(keys ...string) ([]*v.StateEntry, error) {
		return cellstate.Entries(keys, c.state[int32(j)]), nil
	}}
	if change := r.GetReaction(); change != nil {
		_, granted, err := c.granted(change.GetSubscriber(), change.GetGrantId(), change.GetPosition())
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
