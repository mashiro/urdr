package foundationdb

import (
	"bytes"
	"context"
	"math"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// deliveredTo returns how far a lane can have been delivered, or "" before its
// first event. After a restore that is at least the last event that the restore
// kept, because workers of the lost time can have got it.
func (g *gateway) deliveredTo(j int, l lane) (string, error) {
	if !l.placed() {
		return "", nil
	}
	end := l.Position
	if l.Delivered > l.Checkpoint {
		end = l.DeliveredTo
	}
	former := g.log.At(j, g.log.FormerEnd(j))
	if former == "" {
		return end, nil
	}
	if later, err := g.after(j, former, end); err != nil || !later {
		return end, err
	}
	return former, nil
}

func (g *gateway) RecordFixedSends(ctx context.Context, r *v.RecordFixedSendsRequest) (*v.RecordFixedSendsResponse, error) {
	if err := cellstate.CheckFixedSends(r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(g.log.Epoch(), r); err != nil {
		return nil, err
	}
	return mutate(ctx, g, func(tx fdb.Transaction) (*v.RecordFixedSendsResponse, error) {
		j, err := g.checkFixed(tx, r)
		if err != nil {
			return nil, err
		}
		stored, err := g.readState(tx, j, cellstate.FixedKeys(r))
		if err != nil {
			return nil, err
		}
		current := map[string]*v.StateEntry{}
		for _, e := range stored {
			current[e.GetKey()] = e
		}
		entries, err := cellstate.RecordFixedSends(j, current, r)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if err := g.writeState(tx, j, e.GetKey(), nil, e); err != nil {
				return nil, err
			}
		}
		return &v.RecordFixedSendsResponse{}, nil
	})
}

// checkFixed returns the shard of the event if the caller may report its sends.
// It conflicts with every other change of the lane.
func (g *gateway) checkFixed(tx fdb.Transaction, r *v.RecordFixedSendsRequest) (int, error) {
	name, pos := r.GetSubscriber(), r.GetPosition()
	if r.HasGrantId() {
		j, _, granted, err := g.granted(tx, name, r.GetGrantId(), pos)
		if err != nil {
			return 0, err
		}
		return j, granted.CheckFixed(r)
	}
	j, _, err := g.place(pos)
	if err != nil {
		return 0, err
	}
	current := tx.Get(g.key(j, "lane", name))
	if err := g.checkRunning(tx, j)(); err != nil {
		return 0, err
	}
	if err := g.audited(tx); err != nil {
		return 0, err
	}
	l, err := readLane(current.MustGet())
	if err != nil {
		return 0, err
	}
	if l.Halted {
		return 0, errLaneHalted
	}
	if !l.placed() {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the subscriber has not started")
	}
	end, err := g.deliveredTo(j, l)
	if err != nil {
		return 0, err
	}
	last, err := g.after(j, pos, end)
	if err != nil {
		return 0, err
	}
	if last {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the event was never delivered")
	}
	seen := cellstate.Reconciled{
		Granted:  cellstate.Granted{Subscriber: name, ContractID: l.ContractID},
		Restored: g.log.Restored(),
		// The holder of a grant stops a little before the others go on.
		Busy: l.Active != nil && g.clockNow().Before(l.Active.Expires.Add(skew)),
	}
	if seen.Event, err = g.grantReader(tx, j, nil, "", end)(pos); err != nil {
		return 0, err
	}
	ahead, err := g.after(j, pos, l.Position)
	if err != nil {
		return 0, err
	}
	seen.Passed = !ahead
	if seen.Control, err = g.readState(tx, 0, cellstate.SubscriberKeys(name)); err != nil {
		return 0, err
	}
	parked, err := g.readState(tx, j, []string{cellstate.ParkedKey(name, streamRef(seen.Event))})
	if err != nil {
		return 0, err
	}
	seen.Parked = parked[0]
	return j, seen.CheckOperator(r)
}

// after reports whether a position comes after another one of the shard, which
// is empty before the first event.
func (g *gateway) after(j int, pos, than string) (bool, error) {
	a, err := g.stamp(j, pos)
	if err != nil {
		return false, invalid()
	}
	if than == "" {
		return true, nil
	}
	b, err := g.stamp(j, than)
	if err != nil {
		return false, gap()
	}
	return bytes.Compare(a.Bytes(), b.Bytes()) > 0, nil
}

func (g *gateway) ReadDelivered(ctx context.Context, r *v.ReadDeliveredRequest) (*v.ReadDeliveredResponse, error) {
	if !valid(r.GetSubscriber()) {
		return nil, invalid()
	}
	if err := cellstate.Validate(g.shards, r.GetShard()); err != nil {
		return nil, err
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.ReadDeliveredResponse, error) {
		j := int(r.GetShard())
		l, err := readLane(tx.Get(g.key(j, "lane", r.GetSubscriber())).MustGet())
		if err != nil {
			return nil, err
		}
		if l.Halted {
			return nil, errLaneHalted
		}
		end, err := g.deliveredTo(j, l)
		if err != nil {
			return nil, err
		}
		return v.ReadDeliveredResponse_builder{AfterPosition: l.Position, EndPosition: end}.Build(), nil
	})
}

// checkSettled refuses to give up the events unless each has these entries.
func (g *gateway) checkSettled(tx fdb.ReadTransaction, j int, keys []string) error {
	reads := make([]fdb.FutureByteSlice, len(keys))
	for i, key := range keys {
		reads[i] = tx.Get(g.key(j, "state", key))
	}
	for _, read := range reads {
		if read.MustGet() == nil {
			return cellstate.Unsettled()
		}
	}
	return nil
}

// checkUnsent refuses to delete events that a lane was given and has not
// passed, while the outcome of their fixed sends may be unknown. A handover can
// change the contract, so the deletion conflicts with that. The lane comes
// from a snapshot, and a later grant can reach more of the stream, so a
// deletion that gets this far conflicts with the deliveries of the lane.
func (g *gateway) checkUnsent(tx fdb.Transaction, name string, j int, l lane, ref store.StreamRef) error {
	stored, err := g.readState(tx, 0, []string{cellstate.ContractKey(name)})
	if err != nil {
		return err
	}
	contract, err := cellstate.FixedContract(name, stored[0], ref.Type)
	if err != nil || contract == nil {
		return err
	}
	if err := tx.AddReadConflictKey(g.key(j, "lane", name)); err != nil {
		return err
	}
	if l.Halted {
		return errLaneHalted
	}
	parked, err := g.readState(tx, j, []string{cellstate.ParkedKey(name, ref)})
	if err != nil {
		return err
	}
	from := uint64(math.MaxUint64)
	if parked[0].GetVersion() != 0 {
		parks, err := cellstate.ReadParks(parked)
		if err != nil {
			return err
		}
		from = parks.Next(ref)
	}
	events, err := g.unpassed(tx.Snapshot(), j, l, ref, from)
	if err != nil {
		return err
	}
	keys, err := cellstate.Settlements(contract, ref, events)
	if err != nil {
		return err
	}
	return g.checkSettled(tx, j, keys)
}

// unpassed returns the events of a stream that the lane was given and has not
// passed, the newest first and at most one more than MaxUnsettled. They are the
// ones after the checkpoint and those from the first held version.
func (g *gateway) unpassed(tx fdb.ReadTransaction, j int, l lane, ref store.StreamRef, held uint64) ([]cellstate.EventRef, error) {
	raw := tx.Get(g.streamKey("head", ref)).MustGet()
	head, err := g.headNumber(raw)
	if err != nil {
		return nil, err
	}
	end, err := g.deliveredTo(j, l)
	if err != nil {
		return nil, err
	}
	var out []cellstate.EventRef
	for head > 0 && len(out) <= cellstate.MaxUnsettled {
		n := min(head, widePageSize)
		stamps, err := g.positions(tx, ref, head-n, int(n), raw)
		if err != nil {
			return nil, err
		}
		bodies := make([]fdb.FutureByteSlice, n)
		done := false
		for i := len(stamps) - 1; i >= 0; i-- {
			pos := g.position(j, stamps[i].Bytes())
			undelivered, err := g.after(j, pos, end)
			if err != nil {
				return nil, err
			}
			ahead, err := g.after(j, pos, l.Position)
			if err != nil {
				return nil, err
			}
			if end == "" || undelivered {
				continue
			}
			if !ahead && head-n+uint64(i)+1 < held {
				done = true // So has the lane every earlier version.
				break
			}
			bodies[i] = tx.Get(g.key(j, "log", stamps[i]))
		}
		for i := len(bodies) - 1; i >= 0; i-- {
			if bodies[i] == nil {
				continue
			}
			rec := new(v.ClusterRecord)
			if _, ok := decodeEvent(bodies[i].MustGet(), rec); !ok || streamRef(rec) != ref {
				return nil, gap()
			}
			out = append(out, cellstate.EventRef{Position: g.position(j, stamps[i].Bytes()), Case: rec.GetEvent().GetEventCase()})
		}
		if done {
			break
		}
		head -= n
	}
	return out, nil
}

func (c *client) RecordFixedSends(ctx context.Context, r *v.RecordFixedSendsRequest) (*v.RecordFixedSendsResponse, error) {
	if err := c.ensureAudit(ctx); err != nil {
		return nil, err
	}
	return c.gateway.RecordFixedSends(ctx, r)
}
