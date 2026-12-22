package foundationdb

import (
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// delivery uses the same conflict-read lane that issued the grant. An
// operator who changes a skip, failure or epoch must write this lane too.
func (g *gateway) delivery(tx fdb.Transaction, j int, name string, l lane, p *v.PullResponse) (*v.PullDeliveryResponse, error) {
	if !l.Failed && l.Skips == 0 {
		return cellstate.Delivery(p, l.Epoch, nil, nil), nil
	}
	var keys []string
	if l.Failed {
		keys = append(keys, cellstate.Failing(name))
	}
	if l.Skips > 0 {
		for _, rec := range p.GetRecords() {
			keys = append(keys, cellstate.SkipKey(name, rec.GetPosition()))
		}
	}
	entries, err := g.readState(tx, j, keys)
	if err != nil {
		return nil, err
	}
	out := v.PullDeliveryResponse_builder{Grant: p, Generation: l.Epoch}
	if l.Failed {
		out.Failure = entries[0]
		entries = entries[1:]
	}
	for i, e := range entries {
		if e.GetVersion() != 0 {
			out.Skipped = append(out.Skipped, uint32(i))
		}
	}
	return out.Build(), nil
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
		if delta.Failed != nil {
			l.Failed = *delta.Failed
		}
		l.Skips += delta.Skips
		l.Retried += delta.Retried
		if l.Retried < 0 || l.Skips < l.Retried {
			return gap()
		}
		tx.Set(key, encode(l))
	}
	return nil
}
