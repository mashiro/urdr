package urdr

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Delivery is a committed event for an application-owned read model.
// Position identifies this event across sources, retries and replays.
// It is opaque and unordered. Use it to deduplicate writes per read model.
type Delivery[E proto.Message] struct {
	Envelope[E]
	Position string
}

func delivery[E proto.Message](source string, e Envelope[E]) Delivery[E] {
	return Delivery[E]{Envelope: e, Position: store.ScopePosition(source, e.Key().String())}
}

// Observe registers a typed event handler on r. Return nil only after the
// destination has accepted the write. A crash before r saves its progress
// can repeat the call. Different shards can call apply concurrently.
func Observe[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], apply func(context.Context, Delivery[E]) error) {
	if stream.app != r.app {
		panic("urdr: observer and stream belong to different applications")
	}
	React(r, stream, func(ctx context.Context, event Reaction[E]) error {
		source := event.c.eventRecord.Source
		if source == "" {
			var err error
			source, err = r.app.engine.Store.Source(ctx)
			if err != nil {
				return err
			}
		}
		return apply(ctx, delivery(source, event.Envelope))
	})
}

// Replay delivers the history of this stream type through the shard heads
// captured at the start. It stops on the first error. It neither resets the
// destination nor changes live reactor checkpoints. Each shard is ordered,
// but there is no cross-shard ordering or snapshot of the destination.
func (s *Stream[S, E]) Replay(ctx context.Context, apply func(context.Context, Delivery[E]) error) error {
	log := s.app.engine.Store
	source, err := log.Source(ctx)
	if err != nil {
		return err
	}
	heads, err := log.ShardHeads(ctx)
	if err != nil {
		return err
	}
	for shard, head := range heads {
		if err := s.replayShard(ctx, source, int16(shard), head, apply); err != nil {
			return err
		}
	}
	return nil
}

func (s *Stream[S, E]) replayShard(ctx context.Context, source string, shard int16, head uint64, apply func(context.Context, Delivery[E]) error) error {
	for after := uint64(0); after < head; {
		// Bound each read by the captured head even if the handler appends events.
		records, err := s.app.engine.Store.ReadShardAfter(ctx, shard, after, int(min(head-after, engine.BatchSize)))
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return fmt.Errorf("urdr: missing event at %d:%d", shard, after+1)
		}
		for _, rec := range records {
			if err := ctx.Err(); err != nil {
				return err
			}
			after = rec.Seq
			if rec.Stream.Type != s.typ {
				continue
			}
			event, err := s.decode(rec)
			if err != nil {
				return err
			}
			if err := apply(ctx, delivery(source, envelope(rec, event))); err != nil {
				return fmt.Errorf("urdr: replay %s at %s: %w", rec.Stream, rec.Key(), err)
			}
		}
	}
	return nil
}
