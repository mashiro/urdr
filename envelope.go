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
// and metadata. Position is its opaque identity across retries and replays.
type Envelope[E proto.Message] struct {
	Origin     string // Source database identity when supplied.
	Type       string
	ID         string
	Version    uint64
	RecordedAt time.Time
	Metadata   Metadata
	Event      E
	Position   string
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
		Position:   r.Position(),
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
	err := app.engine.Await(ctx, name, token)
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
	Position   string
	Error      string
	RecordedAt time.Time
}

func skipped(ctx context.Context, app *App, name string) ([]Skipped, error) {
	if app.remote != nil {
		return nil, singleStoreError()
	}
	records, err := app.engine.Store.Skipped(ctx, name)
	if err != nil {
		return nil, engine.Failure(err)
	}
	source, err := app.engine.Store.Source(ctx)
	if err != nil {
		return nil, engine.Failure(err)
	}
	out := make([]Skipped, len(records))
	for i, r := range records {
		out[i] = Skipped{Position: store.ScopePosition(source, r.Key.String()), Error: r.Error, RecordedAt: r.RecordedAt}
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
