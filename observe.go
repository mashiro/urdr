package urdr

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

// Delivery is a committed event for an application-owned read model.
// Position identifies this event across sources, retries and replays.
// It is opaque and unordered. Use it to deduplicate writes per read model.
type Delivery[E proto.Message] struct {
	Envelope[E]
}

// Observe registers a typed event handler on the View. Return nil only after the
// destination has accepted the write. A crash before the View saves its progress
// can repeat the call. Different shards can call apply concurrently.
func Observe[S State[S, E], E proto.Message](view *View, stream *Stream[S, E], apply func(context.Context, Delivery[E]) error) {
	r := view.r
	if apply == nil {
		panic("urdr: nil observer")
	}
	if stream.app != r.app {
		panic("urdr: observer and stream belong to different applications")
	}
	observe(r, stream, nil, apply)
}

// ObserveTo registers a typed handler for a single event case of stream on the View,
// using the event union's getter (e.g. (*cartv1.CartEvent).GetItemAdded).
// Return nil only after the destination has accepted the write. A crash before
// the View saves its progress can repeat the call. Different shards can call apply
// concurrently.
func ObserveTo[S State[S, E], E, V proto.Message](
	view *View,
	stream *Stream[S, E],
	get func(E) V,
	apply func(context.Context, Delivery[E], V) error,
) {
	r := view.r
	if get == nil || apply == nil {
		panic("urdr: nil observer")
	}
	if stream.app != r.app {
		panic("urdr: observer and stream belong to different applications")
	}
	cases := []string{string(selectedCase(stream.oneof, get).Name())}
	observe(r, stream, cases, func(ctx context.Context, d Delivery[E]) error {
		if v := get(d.Event); v.ProtoReflect().IsValid() {
			return apply(ctx, d, v)
		}
		return nil
	})
}

func observe[S State[S, E], E proto.Message](r *reactor, stream *Stream[S, E], cases []string, apply func(context.Context, Delivery[E]) error) {
	r.addGroupHandler(stream.typ, cases, "", "")
	react(r, stream, cases, func(ctx context.Context, event reaction[E]) error {
		return apply(ctx, Delivery[E]{Envelope: event.Envelope})
	})
}

// ObserveBatch makes the View handle ordered, single-shard
// batches. After a failure, apply gets the events of the batch one at a time,
// which finds the failed one. A batch can also be delivered again with
// different boundaries. Deduplicate every position at the destination.
func ObserveBatch[S State[S, E], E proto.Message](view *View, stream *Stream[S, E], apply func(context.Context, []Delivery[E]) error) {
	r := view.r
	if len(r.handlers) != 0 || apply == nil {
		panic("urdr: a batch observer needs a handler and its own View")
	}
	Observe(view, stream, func(ctx context.Context, d Delivery[E]) error { return apply(ctx, []Delivery[E]{d}) })
	r.contract.SetBatch(true)
	r.batch = func(ctx context.Context, records []store.Record) (int, error) {
		first := -1
		batch := make([]Delivery[E], 0, len(records))
		for i, rec := range records {
			if rec.Stream.Type != stream.typ {
				continue
			}
			if first < 0 {
				first = i
			}
			event, err := stream.decode(rec)
			if err != nil {
				return first, err
			}
			d := Delivery[E]{Envelope: envelope(rec, event)}
			batch = append(batch, d)
		}
		if first < 0 {
			return len(records), nil
		}
		t := r.app.telemetry
		who := reactorAttrs(r)
		spanCtx, span := t.tracer.Start(ctx, "urdr.observe "+r.name)
		err := r.handlerError(apply(spanCtx, batch))
		t.endReaction(spanCtx, span, who, int64(len(batch)), err)
		if err != nil {
			return first, err
		}
		return len(records), nil
	}
}

// Replay delivers the history of this stream type through the shard heads
// captured at the start. It stops on the first error. It neither resets the
// destination nor changes live checkpoints. Each shard is ordered,
// but there is no cross-shard ordering or snapshot of the destination.
func (s *Stream[S, E]) Replay(ctx context.Context, apply func(context.Context, Delivery[E]) error) error {
	return s.ReplayBatch(ctx, func(ctx context.Context, batch []Delivery[E]) error {
		for _, d := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := apply(ctx, d); err != nil {
				return fmt.Errorf("urdr: replay %s at %s: %w", d.ID, d.Position, err)
			}
		}
		return nil
	})
}

// ReplayBatch replays bounded batches through the initial shard heads.
// The destination controls deduplication and publication of the rebuilt data.
func (s *Stream[S, E]) ReplayBatch(ctx context.Context, apply func(context.Context, []Delivery[E]) error) error {
	return undecided(s.remoteReplayBatch(ctx, apply))
}
