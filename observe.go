package urdr

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// EventDelivery identifies a committed event delivered to an observer
// (Delivery[E]) for deterministic idempotency keys and saga follow-up
// commands (Command.SendDelivery, RemoteCommand.SendDelivery).
type EventDelivery interface {
	deliveryMeta() (position, reactor string, stream store.StreamRef, version uint64, origin store.Origin)
}

// Delivery is a committed event for an application-owned read model or saga.
// Position identifies this event across sources, retries and replays.
// It is opaque and unordered. Use it to deduplicate writes per read model.
type Delivery[E proto.Message] struct {
	Envelope[E]
	Position string
	reactor  string
}

func (d Delivery[E]) deliveryMeta() (position, reactor string, stream store.StreamRef, version uint64, origin store.Origin) {
	return d.Position, d.reactor, store.StreamRef{Type: d.Type, ID: d.ID}, d.Version, store.Origin{
		CausedBy:      d.Key(),
		CorrelationID: d.Metadata.CorrelationID,
		Actor:         d.Metadata.Actor,
	}
}

// EffectKey returns a deterministic UUIDv5 idempotency key for one named side
// effect triggered by this delivery in its observer reactor. Redelivering the
// same event produces the same key; different effects or reactors produce
// distinct keys. Use it as an Idempotency-Key for external APIs or receipt
// tables. It panics if d.Position or effect is empty, or effect exceeds 200
// characters.
func (d Delivery[E]) EffectKey(effect string) string {
	if d.Position == "" || effect == "" || utf8.RuneCountInString(effect) > 200 {
		panic("urdr: Delivery.EffectKey requires a delivery position and an effect name of 1-200 characters")
	}
	return idempotency.Key(d.Position, d.reactor, d.ID, d.Version, effect)
}

func delivery[E proto.Message](source string, e Envelope[E]) Delivery[E] {
	return Delivery[E]{Envelope: e, Position: store.ScopePosition(source, e.Key().String())}
}

func observedDelivery[E proto.Message](source string, r store.Record, e Envelope[E]) Delivery[E] {
	if r.RemotePosition != "" {
		return Delivery[E]{Envelope: e, Position: r.RemotePosition}
	}
	return delivery(source, e)
}

// Observe registers a typed event handler on r. Return nil only after the
// destination has accepted the write. A crash before r saves its progress
// can repeat the call. Different shards can call apply concurrently.
func Observe[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], apply func(context.Context, Delivery[E]) error) {
	if apply == nil {
		panic("urdr: nil observer")
	}
	if stream.app != r.app {
		panic("urdr: observer and stream belong to different applications")
	}
	observe(r, stream, nil, apply)
}

// ObserveTo registers a typed handler for a single event case of stream on r,
// using the event union's getter (e.g. (*cartv1.CartEvent).GetItemAdded).
// Return nil only after the destination has accepted the write. A crash before
// r saves its progress can repeat the call. Different shards can call apply
// concurrently.
func ObserveTo[S State[S, E], E, V proto.Message](
	r *Reactor,
	stream *Stream[S, E],
	get func(E) V,
	apply func(context.Context, Delivery[E], V) error,
) {
	if get == nil || apply == nil {
		panic("urdr: nil observer")
	}
	if stream.app != r.app {
		panic("urdr: observer and stream belong to different applications")
	}
	observe(r, stream, casesTaken(stream.oneof, get), func(ctx context.Context, d Delivery[E]) error {
		if v := get(d.Event); v.ProtoReflect().IsValid() {
			return apply(ctx, d, v)
		}
		return nil
	})
}

func observe[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], cases []string, apply func(context.Context, Delivery[E]) error) {
	react(r, stream, cases, func(ctx context.Context, event Reaction[E]) error {
		source := event.c.eventRecord.Source
		if source == "" {
			var err error
			source, err = event.c.db.Source(ctx)
			if err != nil {
				return err
			}
		}
		d := observedDelivery(source, event.c.eventRecord, event.Envelope)
		d.reactor = r.name
		return apply(ctx, d)
	})
}

// ObserveBatch registers a dedicated reactor for ordered, single-shard
// batches. A failed batch can be delivered again with different boundaries.
// Deduplicate every position at the destination. A skip or give-up policy
// requires isolating the failing record by retrying individually.
func ObserveBatch[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], apply func(context.Context, []Delivery[E]) error) {
	if len(r.handlers) != 0 || apply == nil {
		panic("urdr: a batch observer needs a handler and its own reactor")
	}
	Observe(r, stream, func(ctx context.Context, d Delivery[E]) error { return apply(ctx, []Delivery[E]{d}) })
	r.batch = func(ctx context.Context, db store.Store, records []store.Record, steps []store.Step) (int, func(context.Context, store.Writer) error, error) {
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
				if db == nil {
					return first, nil, engine.ApplyError{Key: rec.Key(), Err: err}
				}
				return r.reactBatch(ctx, db, records, steps)
			}
			source := rec.Source
			if source == "" {
				source, err = db.Source(ctx)
				if err != nil {
					return 0, nil, err
				}
			}
			d := observedDelivery(source, rec, envelope(rec, event))
			d.reactor = r.name
			batch = append(batch, d)
		}
		if first < 0 {
			return len(records), nil, nil
		}
		t := r.app.telemetry
		who := reactorAttrs(r)
		spanCtx, span := t.tracer.Start(ctx, "urdr.observe "+r.name)
		err := apply(spanCtx, batch)
		t.endReaction(spanCtx, span, who, int64(len(batch)), err)
		if err != nil {
			if db != nil && (r.giveUpAfter > 0 || errors.As(err, new(skipError))) {
				return r.reactBatch(ctx, db, records, steps)
			}
			return first, nil, engine.ApplyError{Key: records[first].Key(), Err: err}
		}
		return len(records), nil, nil
	}
}

// Replay delivers the history of this stream type through the shard heads
// captured at the start. It stops on the first error. It neither resets the
// destination nor changes live reactor checkpoints. Each shard is ordered,
// but there is no cross-shard ordering or snapshot of the destination.
func (s *Stream[S, E]) Replay(ctx context.Context, apply func(context.Context, Delivery[E]) error) error {
	return s.ReplayBatch(ctx, func(ctx context.Context, batch []Delivery[E]) error {
		for _, d := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := apply(ctx, d); err != nil {
				return fmt.Errorf("urdr: replay %s at %s: %w", d.ID, d.Key(), err)
			}
		}
		return nil
	})
}

// ReplayBatch replays bounded batches through the initial shard heads.
// The destination controls deduplication and publication of the rebuilt data.
func (s *Stream[S, E]) ReplayBatch(ctx context.Context, apply func(context.Context, []Delivery[E]) error) error {
	if s.app.remote != nil {
		return s.remoteReplayBatch(ctx, apply)
	}
	type capture struct {
		db     store.Store
		source string
		heads  []uint64
	}
	var logs []capture
	for _, member := range s.app.logs() {
		log := member.db
		source, err := log.Source(ctx)
		if err != nil {
			return err
		}
		heads, err := log.ShardHeads(ctx)
		if err != nil {
			return err
		}
		logs = append(logs, capture{log, source, heads})
	}
	for _, log := range logs {
		for shard, head := range log.heads {
			if err := s.replayShard(ctx, log.db, log.source, int16(shard), head, apply); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Stream[S, E]) replayShard(ctx context.Context, db store.Store, source string, shard int16, head uint64, apply func(context.Context, []Delivery[E]) error) error {
	for after := uint64(0); after < head; {
		// Bound each read by the captured head even if the handler appends events.
		records, err := db.ReadShardAfter(ctx, shard, after, int(min(head-after, engine.BatchSize)))
		if err != nil {
			return err
		}
		if len(records) == 0 {
			// Deleted streams can leave the rest of the shard empty.
			return nil
		}
		batch := make([]Delivery[E], 0, len(records))
		for _, rec := range records {
			if err := ctx.Err(); err != nil {
				return err
			}
			// LIMIT counts surviving rows. A gap can expose a later append.
			if rec.Seq > head {
				after = head
				break
			}
			after = rec.Seq
			if rec.Stream.Type != s.typ {
				continue
			}
			event, err := s.decode(rec)
			if err != nil {
				return err
			}
			batch = append(batch, delivery(source, envelope(rec, event)))
		}
		if len(batch) > 0 {
			if err := apply(ctx, batch); err != nil {
				return err
			}
		}
	}
	return nil
}
