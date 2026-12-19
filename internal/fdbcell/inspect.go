//go:build fdb

package fdbcell

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/store"
)

// SubscriberProgress reports one subscriber's aggregate progress across all shards.
type SubscriberProgress struct {
	Source      string
	Name        string
	TotalEvents uint64
	Behind      uint64
	Halted      bool
}

// SubscriberProgress reads all shard counters and each named subscriber's lanes
// at one read version.
func (g *gateway) SubscriberProgress(ctx context.Context, names []string) ([]SubscriberProgress, error) {
	if len(names) == 0 {
		return nil, nil
	}
	out, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*[]SubscriberProgress, error) {
		tails := make([]fdb.FutureByteSlice, g.shards)
		for j := range g.shards {
			tails[j] = tx.Get(g.key("counter", j))
		}
		lanes := make([][]fdb.FutureByteSlice, len(names))
		for i, name := range names {
			if !valid(name) {
				return nil, invalid()
			}
			lanes[i] = make([]fdb.FutureByteSlice, g.shards)
			for j := range g.shards {
				lanes[i][j] = tx.Get(g.key("lane", name, j))
			}
		}
		counts := make([]uint64, g.shards)
		var total uint64
		for j := range g.shards {
			n, err := g.total(tails[j].MustGet())
			if err != nil {
				return nil, err
			}
			counts[j] = n
			total += n
		}
		ps := make([]SubscriberProgress, len(names))
		for i, name := range names {
			var acked uint64
			halted := false
			for j := range g.shards {
				l, err := readLane(lanes[i][j].MustGet())
				if err != nil || l.Halted || !g.validLane(l, counts[j]) {
					halted = true
					continue
				}
				acked += l.Checkpoint
			}
			var behind uint64
			if total > acked {
				behind = total - acked
			}
			ps[i] = SubscriberProgress{
				Source:      g.source,
				Name:        name,
				TotalEvents: total,
				Behind:      behind,
				Halted:      halted,
			}
		}
		return &ps, nil
	})
	if err != nil {
		return nil, err
	}
	return *out, nil
}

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
	result, err := inspectPlacement(g.clusterFile, func(tx probe) (any, error) {
		owners := map[string]map[string]int{}
		for _, s := range samples {
			j := g.shard(s.Ref)
			stamp, e := g.stamp(j, s.Position)
			if e != nil {
				return nil, e
			}
			for kind, key := range map[string]fdb.Key{"head": g.streamKey("head", s.Ref), "history": g.key("log", j, stamp), "outcome": g.streamKey("outcome", s.Ref, s.CommandID)} {
				addresses, err := tx.addresses(key)
				if err != nil {
					return nil, fmt.Errorf("%s %s: %w", kind, s.Ref.ID, err)
				}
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
