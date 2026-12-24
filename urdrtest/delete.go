package urdrtest

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// DeleteStream keeps each position in the shard while removing its contents.
func (c *Cluster) DeleteStream(ctx context.Context, r *v.DeleteStreamRequest) (*v.DeleteStreamResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellatomic.CheckDelete(r); err != nil {
		return nil, err
	}
	ref := cellatomic.Ref(r)
	j := store.Shard(ref, c.shards)
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	records := c.streams[ref]
	if len(records) > 0 {
		last := c.sequence(records[len(records)-1])
		unread := cellatomic.NewUnread(r)
		for key, lane := range c.lanes {
			if key.shard == j && !lane.unstarted {
				if err := lane.Effects.CanDelete(ref); err != nil {
					return nil, err
				}
				unread[key.subscriber] = lane.ack < last || c.state[int32(j)][cellstate.ParkedKey(key.subscriber, ref)] != nil
			}
		}
		if err := unread.Check(r.GetIgnoredSubscribers()); err != nil {
			return nil, err
		}
		for key, lane := range c.lanes {
			if key.shard == j && !lane.unstarted {
				if err := c.checkUnsent(key, lane, ref); err != nil {
					return nil, err
				}
			}
		}
		var unpark []*v.StateChange
		for key := range c.lanes {
			if key.shard == j {
				unpark = append(unpark, cellstate.Delete(cellstate.ParkedKey(key.subscriber, ref), cellstate.Any))
			}
		}
		if _, err := c.applyState(v.ApplyStateRequest_builder{Shard: int32(j), Changes: unpark}.Build()); err != nil {
			return nil, err
		}
		gone := map[string]bool{}
		for _, rec := range records {
			pos := rec.GetPosition()
			gone[pos] = true
			c.logs[j][c.sequence(rec)-1] = v.ClusterRecord_builder{Position: pos}.Build()
		}
		for key := range c.state[int32(j)] {
			if gone[cellstate.StepPosition(key)] {
				delete(c.state[int32(j)], key)
			}
		}
	}
	for k := range c.snaps {
		if k.stream == ref {
			delete(c.snaps, k)
		}
	}
	if groups := c.groups[ref]; len(groups) != 0 {
		c.stale = append(c.stale, groups)
		delete(c.groups, ref)
	}
	delete(c.streams, ref)
	c.deleted[ref] = true
	return &v.DeleteStreamResponse{}, nil
}
