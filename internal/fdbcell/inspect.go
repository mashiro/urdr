//go:build fdb

package fdbcell

import (
	"fmt"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/store"
)

// Progress reads all shard counters and subscriber checkpoints at one read version.
func (g *gateway) Progress(name string) (uint64, uint64, error) {
	result, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		tails := make([]fdb.FutureByteSlice, g.shards)
		lanes := make([]fdb.FutureByteSlice, g.shards)
		for j := range g.shards {
			tails[j] = tx.Get(g.key("counter", j))
			lanes[j] = tx.Get(g.key("lane", name, j))
		}
		var totals [2]uint64
		for j := range g.shards {
			n, err := g.total(tails[j].MustGet())
			if err != nil {
				return nil, err
			}
			l, err := readLane(lanes[j].MustGet())
			if err != nil || !g.validLane(l, n) {
				return nil, gap()
			}
			totals[0] += n
			totals[1] += l.Checkpoint
		}
		return totals, nil
	})
	if err != nil {
		return 0, 0, err
	}
	totals := result.([2]uint64)
	return totals[0], totals[1], nil
}

// Sample identifies a committed command and one event for placement checks.
type Sample struct {
	Ref                 store.StreamRef
	CommandID, Position string
}

// Placement reports storage teams for the sampled heads, log rows and outcomes.
func (g *gateway) Placement(samples []Sample) (int, map[string]map[string]int, error) {
	bounds, err := g.db.(fdb.Database).LocalityGetBoundaryKeys(tuple.Tuple{[]byte(g.domain)}, 0, 0)
	if err != nil {
		return 0, nil, err
	}
	result, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		if e := tx.Options().SetIncludePortInAddress(); e != nil {
			return nil, e
		}
		owners := map[string]map[string]int{}
		for _, s := range samples {
			j := g.shard(s.Ref)
			stamp, e := g.stamp(j, s.Position)
			if e != nil {
				return nil, e
			}
			for kind, key := range map[string]fdb.Key{"head": g.streamKey("head", s.Ref), "history": g.key("log", j, stamp), "outcome": g.streamKey("outcome", s.Ref, s.CommandID)} {
				if len(tx.Get(key).MustGet()) == 0 {
					return nil, fmt.Errorf("missing %s for %s", kind, s.Ref.ID)
				}
				addresses := tx.LocalityGetAddressesForKey(key).MustGet()
				sort.Strings(addresses)
				if owners[kind] == nil {
					owners[kind] = map[string]int{}
				}
				owners[kind][strings.Join(addresses, ",")]++
			}
		}
		return owners, nil
	})
	if err != nil {
		return 0, nil, err
	}
	return len(bounds), result.(map[string]map[string]int), nil
}
