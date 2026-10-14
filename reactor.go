package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Reactor reacts to events with side effects and commands, after they are
// stored. Each event is handled at least once: a reaction that fails is
// retried, and the reactor moves past an event only once its reaction
// succeeds. Commands a reaction sends or schedules carry ids derived from
// the event, so a retried reaction does not run them twice.
type Reactor struct {
	app      *App
	name     string
	handlers map[string][]reactionHandler

	mu  sync.Mutex
	err error
}

type reactionHandler func(ctx context.Context, r store.Record, c *cause) error

// NewReactor registers a reactor. Its name shares the namespace of
// projections.
func NewReactor(app *App, name string) *Reactor {
	app.addProjection(name)
	r := &Reactor{app: app, name: name, handlers: map[string][]reactionHandler{}}
	app.reactors = append(app.reactors, r)
	return r
}

// Reaction is an event to react to. It is the Cause of the commands the
// reaction sends or schedules.
type Reaction[E proto.Message] struct {
	Envelope[E]
	c *cause
}

func (r Reaction[E]) reaction() *cause { return r.c }

// Cause is what derives the ids of the commands a reaction sends or
// schedules: a Reaction.
type Cause interface {
	reaction() *cause
}

// cause numbers the commands one reaction to one event issues; a retried
// reaction issuing them in the same order gives them the same ids.
type cause struct {
	reactor  string
	position uint64
	issued   int
	tx       *sql.Tx
	// origin is what the commands carry on to their events.
	origin store.Origin
}

func (c *cause) nextKey() string {
	c.issued++
	return reactionKey(c.reactor, c.position, c.issued)
}

// React makes the reactor handle the stream type's events with fn.
func React[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], fn func(ctx context.Context, r Reaction[E]) error) {
	r.handlers[stream.typ] = append(r.handlers[stream.typ], func(ctx context.Context, rec store.Record, c *cause) error {
		e, err := stream.decode(rec)
		if err != nil {
			return err
		}
		return fn(ctx, Reaction[E]{Envelope: envelope(rec, e), c: c})
	})
}

// Skip marks a reaction's error as final: the reactor records it and moves
// past the event instead of retrying. The event's other handlers still run.
func Skip(err error) error {
	return skipError{err}
}

type skipError struct{ err error }

func (e skipError) Error() string { return e.err.Error() }
func (e skipError) Unwrap() error { return e.err }

// Skipped returns the events the reactor gave up on (Skip).
func (r *Reactor) Skipped(ctx context.Context) ([]Skipped, error) {
	return skipped(ctx, r.app, r.name)
}

// Retry reacts to an event the reactor gave up on, now, and forgets that it
// did when the reaction succeeds; a reaction that skips it again records
// the new error. It is NotFound when the event was not skipped. Commands
// the reaction sent before keep their ids, so they do not run again.
func (r *Reactor) Retry(ctx context.Context, position uint64) error {
	return retry(ctx, r.app, r.name, position, r.react)
}

// Err returns the error the reactor is retrying, or nil.
func (r *Reactor) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *Reactor) run(ctx context.Context) {
	r.app.engine.React(ctx, r.name, r.apply, func(err error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.err = err
	})
}

func (r *Reactor) apply(ctx context.Context, tx *sql.Tx, records []store.Record) error {
	for _, rec := range records {
		if err := r.react(ctx, tx, rec); err != nil {
			return err
		}
	}
	return nil
}

// react runs the handlers of one event, in the trace of the command that
// appended it.
func (r *Reactor) react(ctx context.Context, tx *sql.Tx, rec store.Record) (err error) {
	t := r.app.telemetry
	ctx, span := t.tracer.Start(continuing(ctx, rec.TraceContext), "urdr.react "+r.name, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("urdr.reactor", r.name), streamAttr(rec.Stream.String()),
			attribute.Int64("urdr.position", int64(rec.Position))))
	defer func() {
		attrs := metric.WithAttributes(attribute.String("urdr.reactor", r.name))
		if err != nil {
			fail(span, err)
			t.failed.Add(ctx, 1, attrs)
		} else {
			t.applied.Add(ctx, 1, attrs)
		}
		span.End()
	}()
	c := &cause{reactor: r.name, position: rec.Position, tx: tx, origin: following(rec)}
	// A command run with ctx, sent or not, follows from the event.
	ctx = withOrigin(ctx, c.origin)
	for _, h := range r.handlers[rec.Stream.Type] {
		err := h(ctx, rec, c)
		if se := (skipError{}); errors.As(err, &se) {
			slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", r.name, "position", rec.Position, "err", se.err)
			if err := r.app.engine.Store.Skip(ctx, tx, r.name, rec.Position, se.err.Error()); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return engine.ApplyError{Err: fmt.Errorf("reactor %s at position %d (%s version %d): %w", r.name, rec.Position, rec.Stream, rec.Version, err)}
		}
	}
	return nil
}

// followerNames are the names the reactor records its positions under.
func (r *Reactor) followerNames() []string {
	return []string{r.name}
}
