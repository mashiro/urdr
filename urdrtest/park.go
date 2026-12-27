package urdrtest

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// parks looks up which of the streams are parked.
func (c *Cluster) parks(sub string, j int, streams []store.StreamRef) (cellstate.Parks, error) {
	if l := c.lanes[laneKey{sub, j}]; l == nil || l.Parked == 0 {
		return cellstate.Parks{}, nil
	}
	entries := make([]*v.StateEntry, len(streams))
	for i, ref := range streams {
		entries[i] = c.state[int32(j)][cellstate.ParkedKey(sub, ref)]
	}
	return cellstate.ReadParks(entries)
}

// pullParked grants the events of the parked streams that are due, or nothing when none
// is due after all.
func (c *Cluster) pullParked(k laneKey, l *testLane, epoch uint64, now time.Time, knows []string, id string) (*v.PullDeliveryResponse, error) {
	streams, err := cellstate.Retry(l.Known(knows), epoch, now, l.index.First)
	if err != nil {
		return nil, err
	}
	if len(streams) == 0 {
		l.RetryAt = l.index.RetryAt(epoch, now)
		return nil, nil
	}
	parks, err := c.parks(k.subscriber, k.shard, streams)
	if err != nil {
		return nil, err
	}
	streams = parks.Page(streams)
	var recs []*v.ClusterRecord
	var catchUps []cellstate.CatchUp
	var entries []*v.StateEntry
	var budget cellatomic.PageBudget
	full := false
	for _, ref := range streams {
		if full || len(recs) == 256 {
			break
		}
		catchUp := cellstate.CatchUp{Stream: ref, From: parks.Next(ref)}
		if catchUp.From == 0 {
			return nil, connect.NewError(connect.CodeDataLoss, "the index names a stream that is not parked")
		}
		for _, rec := range c.streams[ref][catchUp.From-1:] {
			if c.sequence(rec) > l.ack {
				break
			}
			if len(recs) == 256 || !budget.Add(rec) {
				catchUp.More, full = true, true
				break
			}
			recs = append(recs, proto.CloneOf(rec))
			catchUp.Through = rec.GetVersion()
		}
		if catchUp.Through == 0 {
			if full {
				break // Another grant takes it.
			}
			return nil, connect.NewError(connect.CodeDataLoss, "parked stream has no unread events")
		}
		catchUps, entries = append(catchUps, catchUp), append(entries, parks.Entry(ref))
	}
	l.shardTurn = true
	l.active = &testGrant{id: id, catchUps: catchUps, issued: now, expires: now.Add(clusterTestLease)}
	c.grants[l.active.id] = k
	d, err := cellstate.Delivery(v.PullResponse_builder{GrantId: l.active.id, Records: recs}.Build(), epoch, entries, l.Effects)
	if err != nil {
		return nil, err
	}
	d.SetParkRoom(uint32(len(catchUps))) // Their own.
	return d, nil
}

func (c *Cluster) ackParked(k laneKey, l *testLane, req *v.AckRequest, now time.Time) (*v.AckResponse, error) {
	read := c.reader(k.shard, 0, l.ack)
	if err := c.settle(k, cellstate.Settlement{Request: req, Now: now, CatchUps: l.active.catchUps, Read: read, Pending: read}); err != nil {
		return nil, err
	}
	delete(c.grants, l.active.id)
	l.active = nil
	return &v.AckResponse{}, nil
}

func (c *Cluster) settle(k laneKey, s cellstate.Settlement) error {
	s.Effects, s.Needs = c.lanes[k].Effects, c.lanes[k].Needs
	s.Name, s.Now = k.subscriber, s.Now.UTC()
	s.Generation = c.state[0][cellstate.GenerationKey(s.Name)].GetVersion()
	s.Current = map[string]*v.StateEntry{}
	for _, key := range s.Keys() {
		s.Current[key] = c.state[int32(k.shard)][key]
	}
	changes, err := s.Changes()
	if err != nil {
		return err
	}
	skips, err := s.OperatorSkips()
	if err != nil {
		return err
	}
	if _, err = c.applyState(v.ApplyStateRequest_builder{Shard: int32(k.shard), Changes: changes}.Build()); err != nil {
		return err
	}
	c.lanes[k].OperatorSkips += skips
	return nil
}

// reader reads the events of a shard in (after, end], without deleted ones.
func (c *Cluster) reader(j int, after, end uint64) func(string) (*v.ClusterRecord, error) {
	return func(position string) (*v.ClusterRecord, error) {
		shard, n, err := c.place(position)
		if err != nil {
			return nil, err
		}
		if shard != j || n <= after || n > end {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position outside grant")
		}
		if rec := c.logs[j][n-1]; c.readable(rec) {
			return rec, nil
		}
		return nil, nil
	}
}

// readable tells whether workers and readers of the log get an event. One of a
// decided erasure can still be there.
func (c *Cluster) readable(rec *v.ClusterRecord) bool {
	return rec.HasEvent() && !c.deleted[store.StreamRef{Type: rec.GetStreamType(), ID: rec.GetStreamId()}]
}

// held counts the unread events of parked streams, and shows the first of each.
func (c *Cluster) held(sub string, j int, parks cellstate.Parks, first func(string, time.Time)) (n uint64) {
	ack := c.lanes[laneKey{sub, j}].ack
	_ = parks.Each(func(ref store.StreamRef, next uint64) error {
		for i, rec := range c.streams[ref][next-1:] {
			if c.sequence(rec) > ack {
				break
			}
			if i == 0 {
				first(rec.GetPosition(), time.UnixMicro(rec.GetRecordedMicros()))
			}
			n++
		}
		return nil
	})
	return n
}

// ReadFailure returns an event the subscriber fails on.
func (c *Cluster) ReadFailure(ctx context.Context, r *v.ReadFailureRequest) (*v.ReadFailureResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	return cellstate.ReadFailure(ctx, c, r)
}

// ListParked returns one page of parked streams.
func (c *Cluster) ListParked(ctx context.Context, r *v.ListParkedRequest) (*v.ListParkedResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	return cellstate.ListParked(ctx, c, r)
}

// SkipFailure gives up on a failed event.
func (c *Cluster) SkipFailure(ctx context.Context, r *v.SkipFailureRequest) (*v.SkipFailureResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	if pos := r.GetPosition(); pos != "" {
		if _, _, err := c.place(pos); err != nil {
			return nil, c.refuse(ctx, err)
		}
	}
	return cellstate.SkipFailure(ctx, c, r)
}
