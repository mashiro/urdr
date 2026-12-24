package urdrtest

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// RecordFixedSends records what destinations decided about sends without an
// earlier record.
func (c *Cluster) RecordFixedSends(ctx context.Context, r *v.RecordFixedSendsRequest) (*v.RecordFixedSendsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellstate.CheckFixedSends(r); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	j, err := c.checkFixed(ctx, r)
	if err != nil {
		return nil, err
	}
	entries, err := cellstate.RecordFixedSends(int(j), c.state[j], r)
	if err != nil {
		return nil, err
	}
	if c.state[j] == nil {
		c.state[j] = map[string]*v.StateEntry{}
	}
	for _, e := range entries {
		c.state[j][e.GetKey()] = e
	}
	return &v.RecordFixedSendsResponse{}, nil
}

// deliveredTo returns how far the shard of a started lane can have been
// delivered. After a restore that is every event that the restore kept.
func (c *Cluster) deliveredTo(j int, l *testLane) uint64 {
	former, _ := c.keys.decode(c.log.FormerEnd(j)) // 0 without one.
	return max(l.ack, l.delivered, former)
}

// checkFixed returns the shard of the event if the caller may report its sends.
func (c *Cluster) checkFixed(ctx context.Context, r *v.RecordFixedSendsRequest) (int32, error) {
	name, pos := r.GetSubscriber(), r.GetPosition()
	if r.HasGrantId() {
		j, granted, err := c.granted(name, r.GetGrantId(), pos)
		if err != nil {
			return 0, err
		}
		return j, granted.CheckFixed(r)
	}
	j, n, err := c.place(pos)
	if err != nil {
		return 0, err
	}
	l := c.lanes[laneKey{name, j}]
	if l == nil || l.unstarted {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the subscriber has not started")
	}
	event, err := c.reader(j, 0, c.deliveredTo(j, l))(pos)
	if err != nil {
		return 0, connect.NewError(connect.CodeFailedPrecondition, "the event was never delivered")
	}
	seen := cellstate.Reconciled{
		Granted:  cellstate.Granted{Subscriber: name, ContractID: l.contract, Event: event},
		Restored: c.log.Restored(),
		Busy:     l.active != nil && time.Now().Before(l.active.expires),
		Passed:   n <= l.ack,
	}
	for _, key := range cellstate.SubscriberKeys(name) {
		seen.Control = append(seen.Control, c.state[0][key])
	}
	if event != nil {
		seen.Parked = c.state[int32(j)][cellstate.ParkedKey(name, store.StreamRef{Type: event.GetStreamType(), ID: event.GetStreamId()})]
	}
	return int32(j), seen.CheckOperator(r)
}

// ReadDelivered returns how far a shard of a subscriber was delivered.
func (c *Cluster) ReadDelivered(ctx context.Context, r *v.ReadDeliveredRequest) (*v.ReadDeliveredResponse, error) {
	if err := checkSubscriber(ctx, r.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	if err := cellstate.Validate(c.shards, r.GetShard()); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	j := int(r.GetShard())
	l := c.lanes[laneKey{r.GetSubscriber(), j}]
	if l == nil || l.unstarted {
		return &v.ReadDeliveredResponse{}, nil
	}
	at := func(n uint64) string {
		if n == 0 {
			return ""
		}
		return c.logs[j][n-1].GetPosition()
	}
	return v.ReadDeliveredResponse_builder{AfterPosition: at(l.ack), EndPosition: at(c.deliveredTo(j, l))}.Build(), nil
}

// checkSettled refuses to give up the events unless each has these entries.
func (c *Cluster) checkSettled(j int32, keys []string) error {
	for _, key := range keys {
		if c.state[j][key].GetVersion() == 0 {
			return cellstate.Unsettled()
		}
	}
	return nil
}

// checkUnsent refuses to delete events that a lane was given and has not
// passed, while the outcome of their fixed sends may be unknown.
func (c *Cluster) checkUnsent(k laneKey, l *testLane, ref store.StreamRef) error {
	contract, err := cellstate.FixedContract(k.subscriber, c.state[0][cellstate.ContractKey(k.subscriber)], ref.Type)
	if err != nil || contract == nil {
		return err
	}
	key := cellstate.ParkedKey(k.subscriber, ref)
	var parks cellstate.Parks
	if e := c.state[int32(k.shard)][key]; e != nil {
		if parks, err = cellstate.ReadParks([]*v.StateEntry{e}); err != nil {
			return err
		}
	}
	var events []cellstate.EventRef
	end := c.deliveredTo(k.shard, l)
	for _, rec := range c.streams[ref] {
		if n := c.sequence(rec); n <= end && (n > l.ack || parks.Unread(rec)) {
			events = append(events, cellstate.EventRef{Position: rec.GetPosition(), Case: rec.GetEvent().GetEventCase()})
		}
	}
	keys, err := cellstate.Settlements(contract, ref, events)
	if err != nil {
		return err
	}
	return c.checkSettled(int32(k.shard), keys)
}
