package urdrtest

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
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
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	ref := cellatomic.Ref(r)
	if err := c.updateEmission(func(tx emission.Tx) error {
		if err := emission.CheckDelete(tx, ref); err != nil {
			return err
		}
		return tx.Drained(r)
	}); err != nil {
		return nil, err
	}
	c.sweep(ref)
	return &v.DeleteStreamResponse{}, nil
}

// drained fails while a subscriber has unread events of the stream. It returns
// the changes that forget the failures of the others.
func (c *Cluster) drained(r *v.DeleteStreamRequest) ([]*v.StateChange, error) {
	ref := cellatomic.Ref(r)
	j := store.Shard(ref, c.shards)
	records := c.streams[ref]
	if len(records) == 0 {
		return nil, nil
	}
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
	return c.unpark(ref), nil
}

// unpark returns the changes that forget every failure for the stream.
func (c *Cluster) unpark(ref store.StreamRef) (out []*v.StateChange) {
	for key := range c.lanes {
		if key.shard == store.Shard(ref, c.shards) {
			out = append(out, cellstate.Delete(cellstate.ParkedKey(key.subscriber, ref), cellstate.Any))
		}
	}
	return out
}

// sweep removes the contents of a stream for good.
func (c *Cluster) sweep(ref store.StreamRef) {
	j := store.Shard(ref, c.shards)
	gone := map[string]bool{}
	for _, rec := range c.streams[ref] {
		pos := rec.GetPosition()
		gone[pos] = true
		c.logs[j][c.sequence(rec)-1] = v.ClusterRecord_builder{Position: pos}.Build()
	}
	for key := range c.state[int32(j)] {
		if gone[cellstate.StepPosition(key)] {
			delete(c.state[int32(j)], key)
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
	c.dropRows(func(k rowKey) bool { return k.ref == ref })
	delete(c.streams, ref)
	c.deleted[ref] = true
}
