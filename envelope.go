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

// Envelope is a stored event with what urdr stores beside it. The event's own
// message does not name its stream: ID does.
type Envelope[E proto.Message] struct {
	// Origin identifies the database that holds the event.
	Origin string
	// Type and ID are the stream's, e.g. "cart" and "42".
	Type string
	ID   string
	// Version is the event's place in its stream, from 1.
	Version uint64
	// RecordedAt is the time by the clock of the process that appended it.
	RecordedAt time.Time
	Metadata   Metadata
	Event      E
	// Position is the event's opaque identity, the same across retries and
	// replays. Use it to recognize a repeated event, never to order events.
	// The admin service, the CLI and urdr.v1.Event call it the event key.
	Position string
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
