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
	var ticket grantToken
	if json.Unmarshal([]byte(r.GetGrantId()), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return nil, invalid()
	}
	j, name := ticket.Shard, r.GetSubscriber()
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.RecordEffectResponse, error) {
		if err := emission.CheckState(g.log.Epoch(), r); err != nil {
			return nil, err
		}
		current := tx.Get(g.key(j, "lane", name))
		if err := g.checkRunning(tx, j)(); err != nil {
			return nil, err
		}
		if err := g.audited(tx); err != nil {
			return nil, err
		}
		l, err := readLane(current.MustGet())
		if err != nil {
			return nil, err
		}
		if l.Halted {
			return nil, errLaneHalted
		}
		if l.Paused || l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || r.GetGrantId() != string(encode(l.Active.grantToken)) || !g.clockNow().Add(skew).Before(l.Active.Expires) {
			return nil, connect.NewError(connect.CodeAborted, "stale or expired grant")
		}
		if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
			return nil, gap()
		}
		after, end := ticket.Start, ticket.Stop
		if ticket.CatchUp != nil {
			after, end = "", l.Position
		}
		event, err := g.grantReader(tx, j, nil, after, end)(cellstate.ActionPosition(r))
		if err != nil {
			return nil, err
		}
		contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
		if err != nil {
			return nil, err
		}
		if err := cellstate.EffectOwner(r, l.ContractID, contract[0], event, ticket.CatchUp); err != nil {
			return nil, err
		}
		key := cellstate.ActionKey(r)
		failure := cellstate.Settlement{Name: name, CatchUp: ticket.CatchUp}.Key()
		entries, err := g.readState(tx, j, []string{key, failure})
		if err != nil {
			return nil, err
		}
		if err := cellstate.CheckEffectDelivery(r, entries[1]); err != nil {
			return nil, err
		}
		out, next, err := cellstate.RecordEffect(entries[0], r)
		if err != nil || next == nil {
			return out, err
		}
		if r.HasStep() {
			return out, g.writeState(tx, j, key, entries[0], next)
		}
		l.Effects, err = l.Effects.After(event, out)
		if err != nil {
			return nil, err
		}
		// A deletion reads a snapshot of the lanes. Only a new obligation
		// on its particular stream can turn an allowed deletion into a refusal.
		if out.GetStarted() && out.GetRecord().GetAttempt() == 1 {
			if err := tx.AddWriteConflictKey(g.streamKey("pending", streamRef(event))); err != nil {
				return nil, err
			}
		}
		tx.Set(g.key(j, "lane", name), encodeLane(l))
		marker, entry := cellstate.Outstanding(name, out.GetRecord())
		if err := g.writeState(tx, j, marker, nil, entry); err != nil {
			return nil, err
		}
		return out, g.writeState(tx, j, key, entries[0], next)
	})
}
