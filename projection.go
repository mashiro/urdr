package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Envelope is an event with where it is stored.
type Envelope[E proto.Message] struct {
	// Type is the stream type, e.g. "cart".
	Type string
	// ID is the stream id, e.g. "42".
	ID string
	// Version is the event's version in its stream.
	Version uint64
	// Position is the event's global position.
	Position uint64
	// RecordedAt is when the event was stored.
	RecordedAt time.Time
	// Metadata is where the event came from.
	Metadata Metadata
	Event    E
}

func envelope[E proto.Message](r store.Record, e E) Envelope[E] {
	return Envelope[E]{
		Type:       r.Stream.Type,
		ID:         r.Stream.ID,
		Version:    r.Version,
		Position:   r.Position,
		RecordedAt: r.RecordedAt,
		Metadata:   metadataOf(r.Metadata),
		Event:      e,
	}
}

// Projection is an Inline or a Background projection.
type Projection interface {
	on(streamType string, h recordHandler)
}

// On makes the projection apply the stream type's events with fn.
func On[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, tx *sql.Tx, e Envelope[E]) error) {
	p.on(stream.typ, func(ctx context.Context, tx *sql.Tx, r store.Record) error {
		e, err := stream.decode(r)
		if err != nil {
			return err
		}
		return fn(ctx, tx, envelope(r, e))
	})
}

// Inline is a projection applied in the command's transaction: its tables
// are current when the command returns, and its failure fails the command.
type Inline struct {
	app  *App
	name string
}

// NewInline registers an inline projection.
func NewInline(app *App, name string) *Inline {
	app.addProjection(name)
	return &Inline{app: app, name: name}
}

func (p *Inline) on(streamType string, h recordHandler) {
	p.app.inline[streamType] = append(p.app.inline[streamType], func(ctx context.Context, tx *sql.Tx, r store.Record) error {
		if err := h(ctx, tx, r); err != nil {
			return fmt.Errorf("projection %s at %s version %d: %w", p.name, r.Stream, r.Version, err)
		}
		return nil
	})
}

// Background is a projection applied by Run after the command, in global
// order; its tables may lag.
type Background struct {
	app      *App
	name     string
	handlers map[string][]recordHandler

	mu  sync.Mutex
	err error
}

// NewBackground registers a background projection.
func NewBackground(app *App, name string) *Background {
	app.addProjection(name)
	b := &Background{app: app, name: name, handlers: map[string][]recordHandler{}}
	app.background = append(app.background, b)
	return b
}

func (p *Background) on(streamType string, h recordHandler) {
	p.handlers[streamType] = append(p.handlers[streamType], h)
}

// Await waits until the projection has applied the event at the position,
// so a query reads the client's own writes: the client passes the position
// from a command's response. It returns at once for position 0.
func (p *Background) Await(ctx context.Context, position uint64) error {
	if position == 0 {
		return nil
	}
	err := p.app.engine.Await(ctx, p.name, position, p.Err)
	switch {
	case err == nil || errors.Is(err, ctx.Err()):
		return err
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.Errorf(connect.CodeInvalidArgument, "no event at %d", position)
	default:
		return engine.Failure(err)
	}
}

// Err returns why the projection stopped in this process, or nil.
func (p *Background) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

func (p *Background) run(ctx context.Context) {
	p.app.engine.Project(ctx, p.name, p.apply, func(err error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.err = err
	})
}

func (p *Background) apply(ctx context.Context, tx *sql.Tx, records []store.Record) error {
	for i, r := range records {
		if err := p.project(ctx, tx, r); err != nil {
			return engine.ApplyError{Index: i, Err: fmt.Errorf("projection %s at position %d (%s version %d): %w", p.name, r.Position, r.Stream, r.Version, err)}
		}
	}
	return nil
}

// project applies one event, in the trace of the command that appended it.
func (p *Background) project(ctx context.Context, tx *sql.Tx, r store.Record) (err error) {
	t := p.app.telemetry
	ctx, span := t.tracer.Start(continuing(ctx, r.TraceContext), "urdr.project "+p.name, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("urdr.projection", p.name), streamAttr(r.Stream.String()),
			attribute.Int64("urdr.position", int64(r.Position))))
	defer func() {
		if err != nil {
			fail(span, err)
		} else {
			t.applied.Add(ctx, 1, metric.WithAttributes(attribute.String("urdr.projection", p.name)))
		}
		span.End()
	}()
	for _, h := range p.handlers[r.Stream.Type] {
		if err := h(ctx, tx, r); err != nil {
			return err
		}
	}
	return nil
}
