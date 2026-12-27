package urdrtest

import (
	"context"
	"slices"
	"strings"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

// GetState reads a snapshot of all requested entries.
func (c *Cluster) GetState(ctx context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j := r.GetShard()
	if err := cellstate.Validate(c.shards, j, r.GetKeys()...); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	var marker *v.StateEntry
	if r.GetSubscriber() != "" {
		marker = c.state[0][cellstate.GenerationKey(r.GetSubscriber())]
	}
	return cellstate.Snapshot(cellstate.Entries(r.GetKeys(), c.state[j]), marker, c.log.Restored())
}

// ScanState returns a page of matching keys in byte order.
func (c *Cluster) ScanState(ctx context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	j := r.GetShard()
	if err := cellstate.Validate(c.shards, j); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	return v.ScanStateResponse_builder{Entries: c.scanState(j, r.GetPrefix(), r.GetAfter(), int(r.GetLimit()))}.Build(), nil
}

func (c *Cluster) scanState(j int32, prefix, after string, limit int) []*v.StateEntry {
	var keys []string
	for k := range c.state[j] {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return cellstate.Entries(keys[:min(len(keys), limit)], c.state[j])
}

// ApplyState checks all versions before publishing any changes.
func (c *Cluster) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellstate.CheckApply(c.shards, r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	return c.applyState(r)
}

func (c *Cluster) applyState(r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	j := r.GetShard()
	next, err := cellstate.Update(c.state[j], r)
	if err != nil {
		return nil, err
	}
	changes, err := cellstate.DeliveryChanges(c.state[j], next)
	if err != nil {
		return nil, err
	}
	if name := r.GetSubscriber(); name != "" {
		owners := func() ([]cellstate.Owner, error) { return c.owners(name), nil }
		if err := cellstate.CheckSubscriber(c.state[0][cellstate.GenerationKey(name)], c.state[0][cellstate.ContractKey(name)], r, c.log.Restored(), owners, c.state[j], changes); err != nil {
			return nil, err
		}
	}
	if name := r.GetSubscriber(); changes[name].ActionSkip != "" {
		if l := c.lanes[laneKey{name, int(j)}]; l != nil {
			if err := c.giveUp(l, name, j, changes[name].ActionSkip); err != nil {
				return nil, err
			}
		}
	}
	for name, delta := range changes {
		k := laneKey{name, int(j)}
		if c.lanes[k] == nil {
			c.lanes[k] = c.newLane(name)
		}
		l, now := c.lanes[k], time.Now()
		if len(delta.Damaged) > 0 {
			delta.Repair(slices.DeleteFunc(slices.Clone(l.index), func(s cellstate.Slot) bool { return !s.Has(delta.Damaged) }))
		}
		if delta.Revoke && l.active != nil {
			delete(c.grants, l.active.id)
			l.active = nil
		}
		l.Lane = delta.Apply(l.Lane, now)
		if delta.Reindex() {
			l.index = l.index.Change(delta)
			l.RetryAt = l.index.RetryAt(c.state[0][cellstate.GenerationKey(name)].GetVersion(), now)
		}
	}
	if c.state[j] == nil {
		c.state[j] = map[string]*v.StateEntry{}
	}
	for k, e := range next {
		if e == nil || c.deletedStep(int(j), k) {
			delete(c.state[j], k)
		} else {
			c.state[j][k] = e
		}
	}
	return &v.ApplyStateResponse{}, nil
}

// giveUp removes the sends of a skipped event.
func (c *Cluster) giveUp(l *testLane, name string, j int32, position string) error {
	effects, open := l.Effects.GiveUp(position)
	if !open {
		return nil
	}
	var markers []*v.StateEntry
	for k, e := range c.state[j] {
		if strings.HasPrefix(k, cellstate.SendMarkers(position)) {
			markers = append(markers, e)
		}
	}
	gone, err := cellstate.GivenUp(name, markers)
	if err != nil {
		return err
	}
	for _, k := range gone {
		delete(c.state[j], k)
	}
	l.Effects = effects
	return nil
}

// deletedStep reports whether a key names a step of an event that the log does
// not have any more. Nothing would clean it up. A key without a position of this
// log is not a step of an event.
func (c *Cluster) deletedStep(j int, key string) bool {
	shard, n, err := c.place(cellstate.StepPosition(key))
	return err == nil && shard == j && (n > uint64(len(c.logs[j])) || !c.logs[j][n-1].HasEvent())
}
