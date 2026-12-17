package urdr

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// Envelope is a stored event together with its stream, version, timestamp,
// and metadata. Its place in the log is Key.
type Envelope[E proto.Message] struct {
	Origin     string // Original database for imported history, empty for local events.
	Type       string
	ID         string
	Version    uint64
	RecordedAt time.Time
	Metadata   Metadata
	Event      E

	key store.EventKey
}

// Key returns the event's numeric log key, "<shard>:<seq>".
// For remote deliveries without a numeric sequence it is unset.
// Use Delivery.Position for deduplication across all layouts.
func (e Envelope[E]) Key() store.EventKey {
	return e.key
}

// WithKey returns e with the given key, for a test that makes an event.
func (e Envelope[E]) WithKey(key store.EventKey) Envelope[E] {
	e.key = key
	return e
}

// IdempotencyKey derives a deterministic UUID for one external side effect
// from the event's natural identity (run, stream, version, effect).
func (e Envelope[E]) IdempotencyKey(effect string) string {
	return idempotency.Key(e.Metadata.RunID, e.Type, e.ID, e.Version, effect)
}

func envelope[E proto.Message](r store.Record, e E) Envelope[E] {
	return Envelope[E]{
		Origin:     r.Source,
		Type:       r.Stream.Type,
		ID:         r.Stream.ID,
		Version:    r.Version,
		key:        r.Key(),
		RecordedAt: r.RecordedAt,
		Metadata:   metadataOf(r.Metadata),
		Event:      e,
	}
}

func awaitFollower(ctx context.Context, app *App, name, token string) error {
	if token == "" {
		return nil
	}
	if app.remote != nil {
		return app.remote.await(ctx, name, token)
	}
	e, err := app.tokenEngine(token)
	if err != nil {
		return err
	}
	err = e.Await(ctx, name, token)
	switch {
	case err == nil || errors.Is(err, ctx.Err()) || connect.CodeOf(err) == connect.CodeInvalidArgument:
		return err
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.Errorf(connect.CodeInvalidArgument, "no event for token %q", token)
	default:
		return engine.Failure(err)
	}
}

// Skipped is an event a reactor gave up on.
type Skipped struct {
	Key        store.EventKey
	Error      string
	RecordedAt time.Time
}

func skipped(ctx context.Context, app *App, name string) ([]Skipped, error) {
	if app.cluster != nil || app.remote != nil {
		return nil, singleStoreError()
	}
	records, err := app.engine.Store.Skipped(ctx, name)
	if err != nil {
		return nil, engine.Failure(err)
	}
	out := make([]Skipped, len(records))
	for i, r := range records {
		out[i] = Skipped(r)
	}
	return out, nil
}

func skipFailedErr(err error, name string, key store.EventKey) error {
	switch {
	case errors.Is(err, store.ErrNotFailing) && !key.IsZero():
		return connect.Errorf(connect.CodeFailedPrecondition, "%s does not fail on the event %s", name, key).WithCause(err)
	case errors.Is(err, store.ErrNotFailing):
		return connect.Errorf(connect.CodeFailedPrecondition, "%s does not fail on an event", name).WithCause(err)
	}
	return engine.Failure(err)
}

func notSkipped(name string, key store.EventKey) error {
	return connect.NewError(connect.CodeNotFound, fmt.Sprintf("%s did not skip the event %s", name, key)).WithCause(store.ErrNotSkipped)
}

func retryFailed(err error) error {
	if _, ok := engine.ContextCode(err); ok {
		return engine.Failure(err)
	}
	code := connect.CodeFailedPrecondition
	if connect.CodeOf(err) == connect.CodeUnavailable {
		code = connect.CodeUnavailable
	}
	return connect.NewError(code, err.Error()).WithCause(err)
}
