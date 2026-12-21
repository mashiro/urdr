package urdr

import (
	"context"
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

	return await(ctx, app.cell, name, token)
}

// Skipped is an event a reactor gave up on.
type Skipped struct {
	Position   string
	Error      string
	RecordedAt time.Time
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
