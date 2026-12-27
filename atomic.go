package urdr

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// atomicRequest keeps decisions without claims and rows on the single-stream path.
func (c *Command[S, C]) atomicRequest(ctx context.Context, first *v.CommitDecisionRequest, refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, former []*v.RowChange, next S, reads []*v.RowsRead) (*v.CommitAtomicRequest, error) {
	var changes []*v.UniqueChange
	var rows []*v.RowChange
	var snapshots []store.SnapshotWrite
	if len(events) > 0 {
		after := slices.Clone(before)
		for i, batch := range events {
			after[i] += uint64(len(batch))
		}
		ops, err := c.buildUniques(refs, after, events)
		if err != nil {
			return nil, err
		}
		if rows, err = c.rowChanges(ctx, refs, before, seen, events, former, next); err != nil {
			return nil, err
		}
		if len(refs) == 1 && len(ops)+len(rows)+len(reads) == 0 {
			return nil, nil
		}
		for _, op := range ops {
			changes = append(changes, v.UniqueChange_builder{StreamIndex: uint32(slices.Index(refs, op.Stream)), Namespace: op.Namespace, Claim: op.Claim, Release: op.Release, ReleaseAll: op.ReleaseAll}.Build())
		}
		snapshots = c.snapshot(refs, before, seen, events, next)
	}
	ds := []*v.CommitDecisionRequest{first}
	if len(refs) == 2 {
		second := proto.CloneOf(first)
		second.SetStreamType(refs[1].Type)
		second.SetStreamId(refs[1].ID)
		second.SetExpectedVersion(before[1])
		ds = append(ds, second)
	}
	for i, batch := range events {
		var evs []*v.DecidedEvent
		for _, ev := range batch {
			evs = append(evs, v.DecidedEvent_builder{EventCase: ev.Case, EventNumber: ev.Number, Data: ev.Data}.Build())
		}
		ds[i].SetEvents(evs)
		for _, w := range snapshots {
			if w.Stream == refs[i] && len(batch) > 0 {
				ds[i].SetSnapshot(v.StreamSnapshot_builder{StateVersion: w.StateVersion, Version: w.Snapshot.Version, Data: w.Snapshot.Data}.Build())
			}
		}
	}
	return v.CommitAtomicRequest_builder{Decisions: ds, Uniques: changes, Rows: rows, Reads: reads}.Build(), nil
}
