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
	// Progress reads the entire subscriber at one read version.
	Progress(context.Context, string) ([]ShardProgress, error)
	// DecisionEvents reads the log events of single-event commands. A nil
	// entry means the outcome was absent at the time of the read.
	DecisionEvents(context.Context, []PlacementSample) ([]*v.ClusterRecord, error)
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

// ShardProgress describes a fixed end of one shard and the work up to it.
type ShardProgress struct {
	Committed, Acked uint64
	Blocked          bool
	Oldest           string
	RecordedMicros   int64
}

func (s *ShardProgress) pending(position string, at time.Time) {
	if s.Oldest == "" || s.RecordedMicros > at.UnixMicro() {
		s.Oldest, s.RecordedMicros = position, at.UnixMicro()
	}
}

// Progress subtracts parked events even when the checkpoint reached the end.
func (g *gateway) Progress(ctx context.Context, name string) ([]ShardProgress, error) {
	out, err := read(ctx, g, func(tx fdb.ReadTransaction) (*[]ShardProgress, error) {
		tails := make([]fdb.FutureByteSlice, g.shards)
		lanes := make([]fdb.FutureByteSlice, g.shards)
		for j := range g.shards {
			tails[j] = tx.Get(g.key(j, "counter"))
			lanes[j] = tx.Get(g.key(j, "lane", name))
		}
		progress := make([]ShardProgress, g.shards)
		for j := range g.shards {
			n, err := g.total(tails[j].MustGet())
			if err != nil {
				return nil, err
			}
			l, err := readLane(lanes[j].MustGet())
			if err != nil || !g.soundLane(j, l, n) || l.Halted {
				return nil, gap()
			}
			p := &progress[j]
			p.Committed, p.Acked = n, l.Checkpoint
			p.Blocked = !l.placed() || l.Active != nil || l.Failed || len(l.Effects) != 0
			if l.Parked > 0 {
				parks, err := g.parks(tx, j, g.parkRows(tx, j, name))
				if err != nil {
					return nil, err
				}
				held, err := g.held(tx, j, parks, l, p.pending)
				if err != nil {
					return nil, err
				}
				if held > p.Acked {
					return nil, gap()
				}
				p.Acked -= held
			}
			if n > l.Checkpoint {
				first, err := g.stampedPage(tx, j, l.Position, 1, false)
				if err != nil {
					return nil, err
				}
				if len(first) != 1 {
					return nil, gap()
				}
				p.pending(first[0].GetPosition(), time.UnixMicro(first[0].GetRecordedMicros()))
			}
		}
		return &progress, nil
	})
	if err != nil {
		return nil, err
	}
	return *out, nil
}

// DecisionEvents verifies the stored decision and the actual event at its
// stamp together. Fleet uses a fresh domain without deletion or collection.
func (g *gateway) DecisionEvents(ctx context.Context, samples []PlacementSample) ([]*v.ClusterRecord, error) {
	out, err := read(ctx, g, func(tx fdb.ReadTransaction) (*[]*v.ClusterRecord, error) {
		reads := make([]fdb.FutureByteSlice, len(samples))
		for i, s := range samples {
			reads[i] = tx.Get(g.streamKey("outcome", s.Ref, s.CommandID))
		}
		parts := make([]outcomePart, len(samples))
		keys := make([]fdb.Key, len(samples))
		for i, s := range samples {
			raw := reads[i].MustGet()
			if raw == nil {
				continue
			}
			o, err := parseOutcome(raw)
			if err != nil {
				return nil, err
			}
			if o.counts != [2]uint16{1, 0} || o.epoch != g.log.Epoch() {
				return nil, gap()
			}
			ps, err := o.parts(s.Ref)
			if err != nil || len(ps) != 1 {
				return nil, gap()
			}
			parts[i] = ps[0]
			keys[i] = g.key(g.shard(s.Ref), "log", ps[0].stamp)
			reads[i] = tx.Get(keys[i])
		}
		events := make([]*v.ClusterRecord, len(samples))
		for i, k := range keys {
			if k == nil {
				continue
			}
			r := new(v.ClusterRecord)
			p := parts[i]
			j := g.shard(p.ref)
			raw := reads[i].MustGet()
			if raw == nil {
				return nil, gap()
			}
			if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: k, Value: raw}, r); err != nil {
				return nil, err
			}
			if !r.HasEvent() || streamRef(r) != p.ref || r.GetVersion() != p.version {
				return nil, gap()
			}
			r.SetPosition(g.position(j, p.stamp.Bytes()))
			events[i] = r
		}
		return &events, nil
	})
	if err != nil {
		return nil, err
	}
	return *out, nil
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
