// Package subscriber follows another urdr application's events from Go:
// it keeps its place in a Checkpoint, resubscribes after a failure, and
// retries a failing handler, so that every event is handled at least once.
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

// Checkpoint keeps a subscriber's place: the position to resume after.
// Run saves it after each event is handled, so an event handled just before
// a crash is handled again: the handler must tolerate a repeat.
type Checkpoint interface {
	// Load returns the saved position, or 0 when there is none.
	Load(ctx context.Context) (uint64, error)
	// Save saves the position.
	Save(ctx context.Context, position uint64) error
}

// Option narrows what Run follows.
type Option func(*urdrv1.SubscribeRequest)

// StreamTypes follows only the events of the stream types, e.g. "cart".
func StreamTypes(types ...string) Option {
	return func(r *urdrv1.SubscribeRequest) { r.SetStreamTypes(append(r.GetStreamTypes(), types...)) }
}

// Events follows only the events named "<stream type>.<case>", e.g.
// "cart.item_added".
func Events(names ...string) Option {
	return func(r *urdrv1.SubscribeRequest) { r.SetEvents(append(r.GetEvents(), names...)) }
}

// Retries wait from minRetry, doubling up to maxRetry.
const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Minute
)

// Run follows the events until ctx ends: it subscribes after the
// checkpoint's position, calls handle for each event in the order they
// come, and saves the event's position once handle succeeds. A failing
// handle is retried with the same event, and a failed subscription is made
// again, each waiting longer every time. It returns ctx's error, or an
// error that retrying would not cure: the checkpoint failing to load, or
// the server refusing the subscription as invalid.
//
// The order is the order in which the events' transactions began, so
// positions are not increasing in it; resume only from what Run saved.
func Run(ctx context.Context, client urdrv1connect.EventServiceClient, cp Checkpoint,
	handle func(ctx context.Context, e *urdrv1.Event) error, opts ...Option) error {
	var backoff time.Duration
	for {
		after, err := cp.Load(ctx)
		if err != nil {
			return err
		}
		req := urdrv1.SubscribeRequest_builder{After: after}.Build()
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

// follow runs one subscription until it fails, reporting whether anything
// arrived.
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
		position := msg.GetCheckpoint()
		if e := msg.GetEvent(); e != nil {
			if err := retry(ctx, func() error { return handle(ctx, e) }); err != nil {
				return received, err
			}
			position = e.GetPosition()
		}
		if err := retry(ctx, func() error { return cp.Save(ctx, position) }); err != nil {
			return received, err
		}
	}
}

// retry runs fn until it succeeds or ctx ends.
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

// IdempotencyKey returns a key for one side effect of handling the event,
// for an external service that drops a request whose key it has seen: the
// same each time the event is handled, and different for another event or
// another effect (a name the application gives each kind). It is the key
// urdr.Envelope's IdempotencyKey gives the event in the application that
// appended it.
func IdempotencyKey(e *urdrv1.Event, effect string) string {
	return idempotency.Key(e.GetMetadata().GetRunId(), e.GetStreamType(), e.GetStreamId(), e.GetVersion(), effect)
}

// Decode returns an event's union, e.g. Decode[*cartv1.CartEvent](e).
func Decode[E proto.Message](e *urdrv1.Event) (E, error) {
	var zero E
	msg := zero.ProtoReflect().Type().New().Interface().(E)
	if err := e.GetEvent().UnmarshalTo(msg); err != nil {
		return zero, errors.Join(errors.New("urdr subscriber: decoding "+e.GetStreamType()+" event"), err)
	}
	return msg, nil
}

// Of makes a handler for Run from one typed by the union E that events
// arrive as: a stream type's own, or the one urdr.Expose translates it into,
// e.g. Of(func(ctx context.Context, e *urdrv1.Event, cart *cartv1.CartEvent) error {...}).
// Events of other unions pass it by; narrow Run with StreamTypes to leave
// them out. Events of every stream type that arrives as E reach it.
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
