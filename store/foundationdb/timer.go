package foundationdb

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// ChangeTimer checks the grant on its shard and writes on the one of the timer,
// in one transaction. A worker that has begun may finish after a pause, as it
// may acknowledge the event.
func (g *gateway) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if err := cellstate.CheckTimer(r); err != nil {
		return nil, err
	}
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.ChangeTimerResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), r); err != nil {
			return nil, err
		}
		j := cellstate.TimerShard(g.shards, r.GetTimer())
		running := g.checkRunning(tx, j)
		t := cellstate.TimerTx{Source: g.source, Epoch: g.log.Epoch(), Shard: j, Shards: g.shards, Now: g.clockNow(), Mark: func(ref store.StreamRef) (cellstate.StreamMark, error) { return g.relyOnMark(tx, ref) }, Read: func(keys ...string) ([]*v.StateEntry, error) {
			return g.readState(tx, j, keys)
		}}
		if c := r.GetReaction(); c != nil {
			_, _, granted, err := g.granted(tx, c.GetSubscriber(), c.GetGrantId(), c.GetPosition())
			if err != nil {
				return nil, err
			}
			if t.Cause, err = granted.TimerCause(r.GetTimer(), c); err != nil {
				return nil, err
			}
		}
		out, err := t.Apply(r, func(w *v.ApplyStateRequest) error {
			if err := g.checkRunning(tx, int(w.GetShard()))(); err != nil {
				return err
			}
			_, err := g.applyState(tx, w)
			return err
		})
		if e := running(); e != nil {
			return nil, e
		}
		return out, err
	})
}
