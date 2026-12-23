package urdrtest

import (
	"context"
	"crypto/rand"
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

func (c *Cluster) delivery(k laneKey, grant *v.PullResponse, epoch uint64, failure *v.StateEntry) (*v.PullDeliveryResponse, error) {
	return cellstate.Delivery(grant, epoch, failure, func(pos string) bool {
		return c.state[int32(k.shard)][cellstate.SkipKey(k.subscriber, pos)] != nil
	})
}

// pullParked grants the events of a parked stream that is due, or nothing when
// it is the turn of the shard or no stream is due after all.
func (c *Cluster) pullParked(k laneKey, l *testLane, parks cellstate.Parks, epoch uint64, now time.Time, shard bool) (*v.PullDeliveryResponse, error) {
	ref, ok := parks.Due(epoch, now)
	if !ok {
		l.RetryAt = parks.NextRetry(epoch, now)
		return nil, nil
	}
	if shard {
		return nil, nil
	}
	catchUp := &cellstate.CatchUp{Stream: ref, From: parks.Next(ref)}
	var recs []*v.ClusterRecord
	var budget cellatomic.PageBudget
	for _, rec := range c.streams[ref][catchUp.From-1:] {
		if sequence(rec) > l.ack {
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
	l.active = &testGrant{id: rand.Text(), catchUp: catchUp, issued: now, expires: now.Add(clusterTestLease)}
	c.grants[l.active.id] = k
	d, err := c.delivery(k, v.PullResponse_builder{GrantId: l.active.id, Records: recs}.Build(), epoch, parks.Entry(ref))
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
	s.Name, s.Now = k.subscriber, s.Now.UTC()
	s.Generation = c.state[0][cellstate.GenerationKey(s.Name)].GetVersion()
	s.Current = c.state[int32(k.shard)][s.Key()]
	changes, err := s.Changes()
	if err != nil {
		return err
	}
	_, err = c.applyState(v.ApplyStateRequest_builder{Shard: int32(k.shard), Changes: changes}.Build())
	return err
}

// reader reads the events of a shard in (after, end], without deleted ones.
func (c *Cluster) reader(j int, after, end uint64) func(string) (*v.ClusterRecord, error) {
	return func(position string) (*v.ClusterRecord, error) {
		shard, err := c.ShardOf(position)
		if err != nil {
			return nil, err
		}
		key, err := store.ParseEventKey(position)
		if err != nil || shard != j || key.Seq <= after || key.Seq > end {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position outside grant")
		}
		if rec := c.logs[j][key.Seq-1]; rec.HasEvent() {
			return rec, nil
		}
		return nil, nil
	}
}

// held counts the unread events of parked streams and dates the oldest.
func (c *Cluster) held(sub string, j int) (n uint64, oldest time.Time, err error) {
	parks, err := c.parks(sub, j)
	if err != nil {
		return 0, time.Time{}, err
	}
	oldest = time.Now()
	ack := c.lanes[laneKey{sub, j}].ack
	err = parks.Each(func(ref store.StreamRef, next uint64) error {
		for i, rec := range c.streams[ref][next-1:] {
			if sequence(rec) > ack {
				break
			}
			if at := time.UnixMicro(rec.GetRecordedMicros()); i == 0 && at.Before(oldest) {
				oldest = at
			}
			n++
		}
		return nil
	})
	return n, oldest, err
}

func sequence(rec *v.ClusterRecord) uint64 {
	key, err := store.ParseEventKey(rec.GetPosition())
	if err != nil {
		panic(err)
	}
	return key.Seq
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
	return cellstate.SkipFailure(ctx, c, r)
}

// SkipEvent gives up on an event of a grant.
func (c *Cluster) SkipEvent(ctx context.Context, r *v.SkipEventRequest) (*v.SkipEventResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	return cellstate.SkipEvent(ctx, c, r)
}

// ListSkipped returns one page of skipped events.
func (c *Cluster) ListSkipped(ctx context.Context, r *v.ListSkippedRequest) (*v.ListSkippedResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	return cellstate.ListSkipped(ctx, c, r)
}

// ReadSkipped looks up one skipped event.
func (c *Cluster) ReadSkipped(ctx context.Context, r *v.ReadSkippedRequest) (*v.ReadSkippedResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	return cellstate.ReadSkipped(ctx, c, r)
}

// ClaimRetry claims a skipped event for a retry.
func (c *Cluster) ClaimRetry(ctx context.Context, r *v.ClaimRetryRequest) (*v.ClaimRetryResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	return cellstate.ClaimRetry(ctx, c, r)
}

// FinishRetry ends a claimed retry.
func (c *Cluster) FinishRetry(ctx context.Context, r *v.FinishRetryRequest) (*v.FinishRetryResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	return cellstate.FinishRetry(ctx, c, r)
}

// ForgetRetry removes an event whose retry succeeded.
func (c *Cluster) ForgetRetry(ctx context.Context, r *v.ForgetRetryRequest) (*v.ForgetRetryResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	return cellstate.ForgetRetry(ctx, c, r)
}
