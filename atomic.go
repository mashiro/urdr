package urdr

import (
	"context"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// atomicRequest keeps decisions without claims on the single-stream path.
func (c *Command[S, C]) atomicRequest(first *v.CommitDecisionRequest, refs []store.StreamRef, before []uint64, events [][]store.NewEvent, next S) (*v.CommitAtomicRequest, error) {
	var changes []*v.UniqueChange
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
		if len(refs) == 1 && len(ops) == 0 {
			return nil, nil
		}
		for _, op := range ops {
			changes = append(changes, v.UniqueChange_builder{StreamIndex: uint32(slices.Index(refs, op.Stream)), Namespace: op.Namespace, Claim: op.Claim, Release: op.Release, ReleaseAll: op.ReleaseAll}.Build())
		}
		snapshots = c.snapshot(refs, before, after, next)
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
	return v.CommitAtomicRequest_builder{Decisions: ds, Uniques: changes}.Build(), nil
}

func (c *Command[S, C]) atomicResult(ctx context.Context, refs []store.StreamRef, out *v.CommitAtomicResponse, next S, attempt int, observation *commandTrace) (Result[S], error) {
	if len(out.GetVersions()) != len(refs) {
		return Result[S]{}, connect.NewError(connect.CodeDataLoss, "incomplete atomic result")
	}
	r := v.CommitDecisionResponse_builder{Rejection: out.GetRejection(), Replayed: out.GetReplayed(), Token: out.GetToken()}.Build()
	return c.remoteResult(ctx, refs, r, next, attempt, out.GetVersions(), observation)
}

func (c *Command[S, C]) lookupPair(ctx context.Context, refs []store.StreamRef, key string, hash []byte, ephemeral bool) (*v.LookupAtomicResponse, error) {
	return c.app.cell.LookupAtomic(ctx, v.LookupAtomicRequest_builder{
		First:            v.LookupDecisionRequest_builder{StreamType: refs[0].Type, StreamId: refs[0].ID, Command: c.name, CommandId: key, Payload: hash, EphemeralOutcome: ephemeral}.Build(),
		SecondStreamType: refs[1].Type, SecondStreamId: refs[1].ID,
	}.Build())
}
