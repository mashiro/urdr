package foundationdb

import (
	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// delivery uses the same conflict-read lane that issued the grant. An
// operator who changes a failure or epoch must write this lane too.
func (g *gateway) delivery(tx fdb.Transaction, j int, name string, l lane, p *v.PullResponse) (*v.PullDeliveryResponse, error) {
	var failures []*v.StateEntry
	if l.Failed {
		var err error
		if failures, err = g.readState(tx, j, []string{cellstate.Failing(name)}); err != nil {
			return nil, err
		}
	}
	return cellstate.Delivery(p, l.Epoch, failures, l.Effects)
}

// giveUp removes the sends of a skipped event.
func (g *gateway) giveUp(tx fdb.Transaction, j int, name, position string) error {
	r := v.ScanStateRequest_builder{Shard: int32(j), Prefix: cellstate.SendMarkers(position)}.Build()
	rng, err := g.stateRange(r)
	if err != nil {
		return err
	}
	page, err := g.scanPage(tx, r, rng)
	if err != nil {
		return err
	}
	gone, err := cellstate.GivenUp(name, page.GetEntries())
	for _, k := range gone {
		tx.Clear(g.key(j, "state", k))
		tx.ClearRange(tupleChildren(g.key(j, "state", []byte(k))))
	}
	return err
}

// indexDelivery updates the summary in the same transaction as the state
// change.
func (g *gateway) indexDelivery(tx fdb.Transaction, j int, changes map[string]cellstate.DeliveryChange) error {
	for name, delta := range changes {
		if !valid(name) {
			return invalid()
		}
		key := g.key(j, "lane", name)
		l, err := readLane(tx.Get(key).MustGet())
		if err != nil {
			return err
		}
		if l.Generation == 0 {
			// Only an operator who cleared the lane leaves failures without
			// one. The next start clears them.
			if delta.Known {
				return connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q has no position on shard %d: start it again", name, j)
			}
			l.Generation = 1
			l.Unstarted = true
		}
		if effects, open := l.Effects.GiveUp(delta.ActionSkip); open {
			if err := g.giveUp(tx, j, name, delta.ActionSkip); err != nil {
				return err
			}
			l.Effects = effects
		}
		if delta.Revoke {
			l.Active = nil
		}
		if err := g.repair(tx, j, name, &delta); err != nil {
			return err
		}
		l.Lane = delta.Apply(l.Lane, g.clockNow())
		if delta.Reindex() {
			for _, s := range delta.Drop {
				tx.Clear(g.slotKey(j, name, s))
			}
			for _, s := range delta.Add {
				tx.Set(g.slotKey(j, name, s), nil)
			}
			if l.RetryAt, err = g.retryAt(tx, j, name, l.Epoch); err != nil {
				return err
			}
		}
		if l.Parked < 0 {
			return gap()
		}
		if l.Unstarted || delta.Parked > 0 {
			g.setBack(tx, j, name)
		}
		tx.Set(key, encodeLane(l))
	}
	return nil
}
