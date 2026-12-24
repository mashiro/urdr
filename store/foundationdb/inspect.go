package foundationdb

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// Inspector exposes diagnostics on a local FoundationDB cell.
type Inspector interface {
	Auditor
	// Progress returns the event and acknowledgement counts for a subscriber.
	Progress(subscriber string) (events, acknowledged uint64, err error)
	// Placement returns the boundary count and key counts by category and storage team.
	Placement(context.Context, string, []PlacementSample) (int, map[string]map[string]int, error)
}

// PlacementSample identifies a committed command and one event for placement checks.
type PlacementSample struct {
	Ref                 store.StreamRef
	CommandID, Position string
}

// SubscriberProgress reads all shard counters and each named subscriber's lanes
// at one read version.
func (g *gateway) SubscriberProgress(ctx context.Context, names []string) ([]urdr.Progress, error) {
	out, err := read(ctx, g, func(tx fdb.ReadTransaction) (*[]urdr.Progress, error) {
		tails := make([]fdb.FutureByteSlice, g.shards)
		for j := range g.shards {
			tails[j] = tx.Get(g.key(j, "counter"))
		}
		lanes := make([][]fdb.FutureByteSlice, len(names))
		for i, name := range names {
			if !valid(name) {
				return nil, invalid()
			}
			lanes[i] = make([]fdb.FutureByteSlice, g.shards)
			for j := range g.shards {
				lanes[i][j] = tx.Get(g.key(j, "lane", name))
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
		ps := make([]urdr.Progress, len(names))
		for i, name := range names {
			var acked uint64
			var parked int
			var standing cellstate.Standing
			halted, paused, unplaced := false, false, false
			var version uint64
			missing := false
			for j := range g.shards {
				raw := lanes[i][j].MustGet()
				missing = missing || raw == nil
				l, err := readLane(raw)
				version = max(version, l.HandlerVersion)
				if err != nil || l.Halted || !g.validLane(l, counts[j]) {
					halted = true
					continue
				}
				paused = paused || l.Paused
				standing.Frozen = standing.Frozen || l.Frozen
				unplaced = unplaced || !l.placed()
				acked += l.Checkpoint
				streams := 0
				if l.Parked > 0 {
					parks, err := g.parks(tx, j, g.parkRows(tx, j, name))
					if err != nil {
						return nil, err
					}
					held, err := g.held(tx, j, parks, l, standing.Event)
					if err != nil {
						return nil, err
					}
					streams = parks.Len()
					parked += streams
					acked -= held
					standing.Parks(parks)
				}
				standing.Lane(l.Lane, streams)
				if l.Failed {
					entries, err := g.readState(tx, j, []string{cellstate.Failing(name)})
					if err != nil {
						return nil, err
					}
					if err := standing.Failure(entries[0]); err != nil {
						return nil, err
					}
				}
				first, err := g.firstUnread(tx, j, l, counts[j])
				if err != nil {
					return nil, err
				}
				if first != nil {
					standing.Event(first.GetPosition(), time.UnixMicro(first.GetRecordedMicros()))
				}
			}
			if missing {
				// The marker tells what such a lane will be.
				key := cellstate.GenerationKey(name)
				entries, err := g.readState(tx, 0, []string{key})
				if err != nil {
					return nil, err
				}
				marker, err := cellstate.Snapshot(nil, entries[0], g.log.Restored())
				if err != nil {
					return nil, err
				}
				paused = paused || marker.GetPaused()
			}
			var behind uint64
			if total > acked {
				behind = total - acked
			}
			ps[i] = urdr.Progress{
				Source:      g.source,
				Name:        name,
				TotalEvents: total,
				Behind:      behind, Lag: standing.Lag(),
				Stopped: halted, Paused: paused, Parked: parked,
				HandlerVersion: version, Outstanding: urdr.Outstanding(standing),
			}
			switch {
			case halted:
				ps[i].Err = errLaneHalted
			case unplaced && tx.Get(g.key(0, "started", name)).MustGet() != nil:
				// An operator cleared a lane, and no registration followed.
				ps[i].Stopped, ps[i].Err = true, errUnplaced(name)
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
	totals, err := read(context.Background(), g, func(tx fdb.ReadTransaction) (*[2]uint64, error) {
		tails := make([]fdb.FutureByteSlice, g.shards)
		lanes := make([]fdb.FutureByteSlice, g.shards)
		for j := range g.shards {
			tails[j] = tx.Get(g.key(j, "counter"))
			lanes[j] = tx.Get(g.key(j, "lane", name))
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
		return &totals, nil
	})
	if err != nil {
		return 0, 0, err
	}
	return totals[0], totals[1], nil
}

// Placement reports the teams holding sampled decisions and the keys written
// at each active shard's tail after the subscriber catches up.
func (g *gateway) Placement(ctx context.Context, subscriber string, samples []PlacementSample) (int, map[string]map[string]int, error) {
	bounds, err := g.db.(fdb.Database).LocalityGetBoundaryKeys(tuple.Tuple{[]byte(g.domain)}, 0, 0)
	if err != nil {
		return 0, nil, err
	}
	cuts, err := g.CaptureReplay(ctx, new(v.CaptureReplayRequest))
	if err != nil {
		return 0, nil, err
	}
	result, err := inspectPlacement(g.clusterFile, func(tx probe) (any, error) {
		owners := map[string]map[string]int{}
		record := func(kind string, key fdb.Key) error {
			addresses, err := tx.addresses(key)
			if err != nil {
				return fmt.Errorf("%s %x: %w", kind, []byte(key), err)
			}
			sort.Strings(addresses)
			if owners[kind] == nil {
				owners[kind] = map[string]int{}
			}
			owners[kind][strings.Join(addresses, ",")]++
			return nil
		}
		if err := record("audit", g.auditKey()); err != nil {
			return nil, err
		}
		for _, cut := range cuts.GetCuts() {
			j := int(cut.GetShard())
			stamp, err := g.stamp(j, cut.GetEndPosition())
			if err != nil {
				return nil, err
			}
			if err := record("log", g.key(j, "log", stamp)); err != nil {
				return nil, err
			}
			if err := record("counter", g.key(j, "counter")); err != nil {
				return nil, err
			}
			if err := record("lane", g.key(j, "lane", subscriber)); err != nil {
				return nil, err
			}
		}
		for _, s := range samples {
			if err := record("head", g.streamKey("head", s.Ref)); err != nil {
				return nil, err
			}
			if err := record("outcome", g.streamKey("outcome", s.Ref, s.CommandID)); err != nil {
				return nil, err
			}
			if s.Position != "" {
				j := g.shard(s.Ref)
				stamp, err := g.stamp(j, s.Position)
				if err != nil {
					return nil, err
				}
				if err := record("history", g.key(j, "log", stamp)); err != nil {
					return nil, err
				}
			}
		}
		return owners, nil
	})
	if err != nil {
		return 0, nil, err
	}
	return len(bounds), result.(map[string]map[string]int), nil
}
