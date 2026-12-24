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

func (g *gateway) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if err := cellstate.CheckEffect(r); err != nil {
		return nil, err
	}
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.RecordEffectResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), r); err != nil {
			return nil, err
		}
		j, paused, granted, err := g.granted(tx, r.GetSubscriber(), r.GetGrantId(), r.GetSend().GetPosition())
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
		entries, err := g.readState(tx, j, []string{key})
		if err != nil {
			return nil, err
		}
		out, next, err := cellstate.RecordEffect(entries[0], r)
		if err != nil || next == nil {
			return out, err
		}
		return out, g.writeState(tx, j, key, entries[0], next)
	})
}

func staleGrant() error { return connect.NewError(connect.CodeAborted, "stale or expired grant") }

// granted reads what allows the holder of a grant to act on one of its events.
// It conflicts with everything that ends the grant.
func (g *gateway) granted(tx fdb.Transaction, name, id, pos string) (j int, paused bool, out cellstate.Granted, err error) {
	var ticket grantToken
	if json.Unmarshal([]byte(id), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return 0, false, out, invalid()
	}
	j = ticket.Shard
	current := tx.Get(g.key(j, "lane", name))
	if err := g.checkRunning(tx, j)(); err != nil {
		return 0, false, out, err
	}
	if err := g.audited(tx); err != nil {
		return 0, false, out, err
	}
	l, err := readLane(current.MustGet())
	if err != nil {
		return 0, false, out, err
	}
	if l.Halted {
		return 0, false, out, errLaneHalted
	}
	if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || id != string(encode(l.Active.grantToken)) || !g.clockNow().Add(skew).Before(l.Active.Expires) {
		return 0, false, out, staleGrant()
	}
	if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
		return 0, false, out, gap()
	}
	after, end := ticket.Start, ticket.Stop
	if ticket.CatchUp != nil {
		after, end = "", l.Position
	}
	out = cellstate.Granted{Subscriber: name, ContractID: l.ContractID, CatchUp: ticket.CatchUp}
	if out.Event, err = g.grantReader(tx, j, nil, after, end)(pos); err != nil {
		return 0, false, out, err
	}
	contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
	if err != nil {
		return 0, false, out, err
	}
	failure, err := g.readState(tx, j, []string{cellstate.FailureKey(name, ticket.CatchUp)})
	if err != nil {
		return 0, false, out, err
	}
	out.Contract, out.Failure = contract[0], failure[0]
	return j, l.Paused, out, nil
}
