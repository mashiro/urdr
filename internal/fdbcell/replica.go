//go:build fdb

package fdbcell

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Replica persists immutable history before delivery advances.
type Replica interface {
	Save(context.Context, []*v.ClusterRecord) error
	Read(context.Context, store.StreamRef, uint64, int) map[uint64]*v.ClusterRecord
}

// AttachReplica configures the local reader before serving requests.
func (g *gateway) AttachReplica(r Replica) {
	g.replica = r
	g.tail = new(recentEvents)
}

// CopyAndAdvance persists a pulled page before acknowledging it and
// reserving the next page on that shard. A lost ACK permits redelivery.
func (g *gateway) CopyAndAdvance(ctx context.Context, name string, p *v.PullResponse) (*v.PullResponse, error) {
	if g.replica == nil || len(p.GetRecords()) == 0 {
		return nil, invalid()
	}
	if err := g.replica.Save(ctx, p.GetRecords()); err != nil {
		return nil, err
	}
	for _, rec := range p.GetRecords() {
		g.tail.put(rec)
	}
	return g.ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: p.GetGrantId()}.Build(), true)
}
