// Package subscriber follows another urdr application's events from Go:
// it keeps its opaque shard cursor in a Checkpoint, resubscribes after
// failures, and retries failing handlers for at-least-once delivery.
package subscriber

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/idempotency"
)

// Checkpoint persists a subscriber's opaque shard-watermark cursor.
type Checkpoint interface {
	// Load returns the saved cursor, or "" when there is none.
	Load(ctx context.Context) (string, error)
	// Save persists the updated cursor.
	Save(ctx context.Context, cursor string) error
}

// Option narrows what Run follows.
type Option func(*urdrv1.SubscribeRequest)

// StreamTypes follows only events of the named stream types (e.g. "cart").
func StreamTypes(types ...string) Option {
	return func(r *urdrv1.SubscribeRequest) { r.SetStreamTypes(append(r.GetStreamTypes(), types...)) }
}

// Events follows only events named "<stream type>.<case>", e.g. "cart.item_added".
func Events(names ...string) Option {
	return func(r *urdrv1.SubscribeRequest) { r.SetEvents(append(r.GetEvents(), names...)) }
}

// Shards follows only events from the specified shards for parallel consumption.
func Shards(shards ...uint32) Option {
	return func(r *urdrv1.SubscribeRequest) { r.SetShards(append(r.GetShards(), shards...)) }
}

const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Minute
)

// Run follows events from client until ctx ends, persisting cursor progress
// in cp after each handled event or checkpoint.
func Run(ctx context.Context, client urdrv1connect.EventServiceClient, cp Checkpoint,
	handle func(ctx context.Context, e *urdrv1.Event) error, opts ...Option) error {
	var backoff time.Duration
	for {
		cursor, err := cp.Load(ctx)
		if err != nil {
			return err
		}
		req := urdrv1.SubscribeRequest_builder{Cursor: cursor}.Build()
		for _, opt := range opts {
			opt(req)
		}
		received, err := follow(ctx, client, req, cp, handle)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if connect.CodeOf(err) == connect.CodeInvalidArgument {
			return err
		}
		if received {
			backoff = 0
		}
		backoff = min(max(backoff*2, minRetry), maxRetry)
		slog.WarnContext(ctx, "urdr subscriber: the subscription ended; subscribing again", "in", backoff, "err", err)
		if !sleep(ctx, backoff) {
			return ctx.Err()
		}
	}
}

func follow(ctx context.Context, client urdrv1connect.EventServiceClient, req *urdrv1.SubscribeRequest, cp Checkpoint,
	handle func(ctx context.Context, e *urdrv1.Event) error) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.Subscribe(ctx, req)
	if err != nil {
		return false, err
	}
	defer func() { _ = stream.Close() }()
	received := false
	for {
		msg, err := stream.Receive()
		if err != nil {
			return received, err
		}
		received = true
		if e := msg.GetEvent(); e != nil {
			if err := retry(ctx, func() error { return handle(ctx, e) }); err != nil {
				return received, err
			}
		}
		if cur := msg.GetCursor(); cur != "" {
			if err := retry(ctx, func() error { return cp.Save(ctx, cur) }); err != nil {
				return received, err
			}
		}
	}
}

func retry(ctx context.Context, fn func() error) error {
	var backoff time.Duration
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		backoff = min(max(backoff*2, minRetry), maxRetry)
		slog.WarnContext(ctx, "urdr subscriber: handling an event failed; retrying", "in", backoff, "err", err)
		if !sleep(ctx, backoff) {
			return ctx.Err()
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// IdempotencyKey derives a deterministic UUID for one external side effect
// matching urdr.Envelope.IdempotencyKey.
func IdempotencyKey(e *urdrv1.Event, effect string) string {
	return idempotency.Key(e.GetMetadata().GetRunId(), e.GetStreamType(), e.GetStreamId(), e.GetVersion(), effect)
}

// Decode unmarshals an event's union message.
func Decode[E proto.Message](e *urdrv1.Event) (E, error) {
	var zero E
	msg := zero.ProtoReflect().Type().New().Interface().(E)
	if err := e.GetEvent().UnmarshalTo(msg); err != nil {
		return zero, errors.Join(errors.New("urdr subscriber: decoding "+e.GetStreamType()+" event"), err)
	}
	return msg, nil
}

// Of wraps a typed union handler for Run.
func Of[E proto.Message](handle func(ctx context.Context, e *urdrv1.Event, event E) error) func(ctx context.Context, e *urdrv1.Event) error {
	var zero E
	return func(ctx context.Context, e *urdrv1.Event) error {
		if !e.GetEvent().MessageIs(zero) {
			return nil
		}
		event, err := Decode[E](e)
		if err != nil {
			return err
		}
		return handle(ctx, e, event)
	}
}
