package urdrtest

import (
	"context"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

func (c *Cluster) parks(sub string, j int) (cellstate.Parks, error) {
	l := c.lanes[laneKey{sub, j}]
	if l == nil || l.Parked == 0 {
		return cellstate.Parks{}, nil
	}
	var entries []*v.StateEntry
	for k, e := range c.state[int32(j)] {
		if strings.HasPrefix(k, cellstate.ParkedRoot(sub)) {
			entries = append(entries, e)
		}
	}
	return cellstate.ReadParks(entries)
}

// pullParked grants the events of a parked stream that is due, or nothing when
// it is the turn of the shard or no stream is due after all.
func (c *Cluster) pullParked(k laneKey, l *testLane, parks cellstate.Parks, epoch uint64, now time.Time, behind, shard bool, id string) (*v.PullDeliveryResponse, error) {
	ref, ok := parks.Due(epoch, now, behind)
	if !ok {
		l.RetryAt, l.LaterAt = parks.NextRetry(epoch, now)
		return nil, nil
	}
	if shard {
		return nil, nil
	}
	catchUp := &cellstate.CatchUp{Stream: ref, From: parks.Next(ref)}
	var recs []*v.ClusterRecord
	var budget cellatomic.PageBudget
	for _, rec := range c.streams[ref][catchUp.From-1:] {
		if c.sequence(rec) > l.ack {
			break
		}
		if len(recs) == 256 || !budget.Add(rec) {
			catchUp.More = true
			break
		}
		recs = append(recs, proto.CloneOf(rec))
		catchUp.Through = rec.GetVersion()
	}
	if len(recs) == 0 {
		return nil, connect.NewError(connect.CodeDataLoss, "parked stream has no unread events")
	}
	l.shardTurn = true
	l.active = &testGrant{id: id, catchUp: catchUp, issued: now, expires: now.Add(clusterTestLease)}
	c.grants[l.active.id] = k
	d, err := cellstate.Delivery(v.PullResponse_builder{GrantId: l.active.id, Records: recs}.Build(), epoch, parks.Entry(ref), l.Effects)
	if err != nil {
		return nil, err
	}
	d.SetParkRoom(1) // Its own.
	return d, nil
}

func (c *Cluster) ackParked(k laneKey, l *testLane, req *v.AckRequest, now time.Time) (*v.AckResponse, error) {
	read := c.reader(k.shard, 0, l.ack)
	if err := c.settle(k, cellstate.Settlement{Request: req, Now: now, CatchUp: l.active.catchUp, Read: read, Pending: read}); err != nil {
		return nil, err
	}
	delete(c.grants, l.active.id)
	l.active = nil
	return &v.AckResponse{}, nil
}

func (c *Cluster) settle(k laneKey, s cellstate.Settlement) error {
	s.Effects = c.lanes[k].Effects
	s.Name, s.Now = k.subscriber, s.Now.UTC()
	s.Generation = c.state[0][cellstate.GenerationKey(s.Name)].GetVersion()
	s.Current = c.state[int32(k.shard)][s.Key()]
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
