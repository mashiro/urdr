package foundationdb

import (
	"context"
	"encoding/json"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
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
		t := cellstate.TimerTx{Source: g.source, Epoch: g.log.Epoch(), Shard: j, Now: g.clockNow(), Read: func(keys ...string) ([]*v.StateEntry, error) {
			return g.readState(tx, j, keys)
		}}
		if c := r.GetReaction(); c != nil {
			granted, err := g.granted(tx, c.GetSubscriber(), c.GetGrantId(), c.GetPosition())
			if err != nil {
				return nil, err
			}
			if t.Cause, err = granted.TimerCause(r.GetTimer(), c); err != nil {
				return nil, err
			}
		}
		out, err := t.Apply(r, func(w *v.ApplyStateRequest) error {
			_, err := g.applyState(tx, w)
			return err
		})
		if e := running(); e != nil {
			return nil, e
		}
		return out, err
	})
}

// granted reads what allows the holder of a grant to act on one of its events.
// It conflicts with everything that ends the grant.
func (g *gateway) granted(tx fdb.Transaction, name, id, pos string) (out cellstate.Granted, err error) {
	var ticket grantToken
	if json.Unmarshal([]byte(id), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return out, invalid()
	}
	j := ticket.Shard
	current := tx.Get(g.key(j, "lane", name))
	if err := g.checkRunning(tx, j)(); err != nil {
		return out, err
	}
	if err := g.audited(tx); err != nil {
		return out, err
	}
	l, err := readLane(current.MustGet())
	if err != nil {
		return out, err
	}
	if l.Halted {
		return out, errLaneHalted
	}
	if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || id != string(encode(l.Active.grantToken)) || !g.clockNow().Add(skew).Before(l.Active.Expires) {
		return out, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
		return out, gap()
	}
	after, end := ticket.Start, ticket.Stop
	if ticket.Retry {
		after, end = "", l.Position
	}
	out = cellstate.Granted{Subscriber: name, ContractID: l.ContractID, CatchUps: l.Active.CatchUps}
	if out.Event, err = g.grantReader(tx, j, nil, after, end)(pos); err != nil {
		return out, err
	}
	contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
	if err != nil {
		return out, err
	}
	failure, err := g.readState(tx, j, []string{cellstate.FailureKey(name, out.CatchUps, out.Event)})
	if err != nil {
		return out, err
	}
	out.Contract, out.Failure = contract[0], failure[0]
	return out, nil
}
