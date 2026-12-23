package cellstate

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// Cell adds the calls about deliveries to the state of a Cell.
type Cell interface {
	Storage
	urdrv1connect.CellSubscribersServiceClient
}

// Skipped records an event the subscriber gave up on. It keeps the event from
// being delivered again.
type Skipped struct {
	Position, Error string
	RecordedAt      time.Time
}

// SkipKey identifies one durable skip by its scoped position.
func SkipKey(name, pos string) string { return "skipped/" + Component(name) + "/" + pos }

func (sk Skipped) message() *v.DeliverySkip {
	m := v.DeliverySkip_builder{Position: sk.Position, Error: sk.Error}
	if !sk.RecordedAt.IsZero() {
		m.RecordedMicros = sk.RecordedAt.UnixMicro()
	}
	return m.Build()
}

// SkipEvent implements the call of a Cell that keeps its skips here.
func SkipEvent(ctx context.Context, c Storage, r *v.SkipEventRequest) (*v.SkipEventResponse, error) {
	if err := ValidateVersion(r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	name, pos := r.GetSubscriber(), r.GetPosition()
	j, err := c.ShardOf(pos)
	if err != nil {
		return nil, err
	}
	req := v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: name}
	if r.HasGeneration() {
		// Another handler version starts a generation too.
		req.Generation = new(r.GetGeneration())
	} else {
		req.HandlerVersion = new(r.GetHandlerVersion())
	}
	for {
		sk := Skipped{Position: pos, Error: r.GetError(), RecordedAt: time.Now().UTC()}
		req.Changes = []*v.StateChange{Put(SkipKey(name, pos), sk, 0)}
		if r.GetActor() != "" {
			req.Changes = append(req.Changes, SkipAudit(j, name, pos, r.GetActor()))
		}
		_, err := c.ApplyState(ctx, req.Build())
		if err == nil {
			return &v.SkipEventResponse{}, nil
		}
		if connect.CodeOf(err) != connect.CodeAborted {
			return nil, err
		}
		// Someone else skipped it, a pause began, or the database had a conflict.
		n, readErr := Get(ctx, c, j, SkipKey(name, pos), &Skipped{})
		if readErr != nil {
			return nil, readErr
		}
		if n != 0 {
			return &v.SkipEventResponse{}, nil
		}
		if r.HasGeneration() {
			return nil, err
		}
	}
}

// ListSkipped implements the call of a Cell that keeps its skips here. Its
// pages are in shard and key order.
func ListSkipped(ctx context.Context, c Storage, r *v.ListSkippedRequest) (*v.ListSkippedResponse, error) {
	page := newPage(r.GetLimit())
	first := 0
	prefix, key := SkipKey(r.GetSubscriber(), ""), ""
	if after := r.GetAfter(); after != "" {
		j, err := c.ShardOf(after)
		if err != nil {
			return nil, err
		}
		first, key = j, prefix+after
	}
	var out []*v.DeliverySkip
	for j := first; j < c.Shards(); j++ {
		for {
			count := page.scan()
			entries, err := Scan(ctx, c, j, prefix, key, count)
			if err != nil {
				return nil, err
			}
			for _, e := range entries {
				key = e.GetKey()
				var sk Skipped
				if err := Decode(e, &sk); err != nil {
					return nil, err
				}
				if !page.add(e) {
					return v.ListSkippedResponse_builder{Events: out, Next: out[len(out)-1].GetPosition()}.Build(), nil
				}
				out = append(out, sk.message())
			}
			if len(entries) < count {
				break
			}
		}
		key = ""
	}
	return v.ListSkippedResponse_builder{Events: out}.Build(), nil
}
