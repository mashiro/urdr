package foundationdb

import (
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// delivery uses the same conflict-read lane that issued the grant. An
// operator who changes a skip, failure or epoch must write this lane too. A
// grant that retries a parked stream passes its entry.
func (g *gateway) delivery(tx fdb.Transaction, j int, name string, l lane, p *v.PullResponse, parked *v.StateEntry) (*v.PullDeliveryResponse, error) {
	failure := parked
	var keys []string
	if parked == nil && l.Failed {
		keys = append(keys, cellstate.Failing(name))
	}
	if l.Skips > 0 {
		for _, rec := range p.GetRecords() {
			keys = append(keys, cellstate.SkipKey(name, rec.GetPosition()))
		}
	}
	if len(keys) == 0 {
		return cellstate.Delivery(p, l.Epoch, failure, nil), nil
	}
	entries, err := g.readState(tx, j, keys)
	if err != nil {
		return nil, err
	}
	if parked == nil && l.Failed {
		failure, entries = entries[0], entries[1:]
	}
	skipped := map[string]bool{}
	for _, e := range entries {
		skipped[e.GetKey()] = e.GetVersion() != 0
	}
	return cellstate.Delivery(p, l.Epoch, failure, func(pos string) bool { return skipped[cellstate.SkipKey(name, pos)] }), nil
}

// indexDelivery updates the summary in the same transaction as the state
// change. Retried skips disappear from metrics before their final removal.
func (g *gateway) indexDelivery(tx fdb.Transaction, j int, current, next map[string]*v.StateEntry) error {
	changes, err := cellstate.DeliveryChanges(current, next)
	if err != nil {
		return err
	}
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
			l.Generation = 1
			l.Unstarted = true
		}
		l.Lane = delta.Apply(l.Lane)
		l.Skips += delta.Skips
		l.Retried += delta.Retried
		if l.Retried < 0 || l.Skips < l.Retried || l.Parked < 0 {
			return gap()
		}
		tx.Set(key, encode(l))
	}
	return nil
}
