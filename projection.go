package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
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

// IdempotencyKey returns a key for one side effect of handling the event,
// such as a reaction's email, for an external service that drops a request
// whose key it has seen: the same each time the event is handled, in any
// process, after a crash or a retry, and different for another event or
// another effect (a name the application gives each kind, e.g.
// "confirmation-mail"). It is a UUID derived from the effect and the
// event's run, stream and version, not its position, which a database
// restored from a backup can give a new event; subscriber.IdempotencyKey
// gives the same key for the event an EventService sends.
func (e Envelope[E]) IdempotencyKey(effect string) string {
	return idempotency.Key(e.Metadata.RunID, e.Type, e.ID, e.Version, effect)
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

// OnEvent makes the projection apply one of the stream type's events with
// fn, passing the others by: get is the union's getter for that event, e.g.
// (*cartv1.CartEvent).GetItemAdded. A projection's handlers for a stream
// type run in the order they were registered.
func OnEvent[S State[S, E], E, V proto.Message](p Projection, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, tx *sql.Tx, e Envelope[E], event V) error) {
	On(p, stream, func(ctx context.Context, tx *sql.Tx, e Envelope[E]) error {
		if v := get(e.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, tx, e, v)
		}
		return nil
	})
}

// ProjectionOption configures a projection.
type ProjectionOption func(*projectionOptions)

type projectionOptions struct {
	reset  func(ctx context.Context, tx *sql.Tx) error
	schema string
}

// WithSchema gives a projection the SQL that creates its tables, which
// App.Migrate runs after creating urdr's own, in the same transaction. It
// runs on every Migrate, so it must be safe to repeat (CREATE TABLE IF NOT
// EXISTS ...); it may hold several statements.
func WithSchema(ddl string) ProjectionOption {
	return func(o *projectionOptions) { o.schema = ddl }
}

// WithReset gives a projection a way to empty its tables (e.g. with
// TRUNCATE), which Rebuild runs before applying every event again.
func WithReset(reset func(ctx context.Context, tx *sql.Tx) error) ProjectionOption {
	return func(o *projectionOptions) { o.reset = reset }
}

func projectionOpts(opts []ProjectionOption) projectionOptions {
	var o projectionOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// errNoReset is Rebuild's error for a projection without WithReset.
func errNoReset(name string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "projection %s has no WithReset to rebuild with", name)
}

// Inline is a projection applied in the command's transaction: its tables
// are current when the command returns, and its failure fails the command.
type Inline struct {
	app      *App
	name     string
	reset    func(ctx context.Context, tx *sql.Tx) error
	handlers map[string][]recordHandler
}

// NewInline registers an inline projection.
func NewInline(app *App, name string, opts ...ProjectionOption) *Inline {
	app.addProjection(name)
	o := projectionOpts(opts)
	app.addSchema(name, o.schema)
	p := &Inline{app: app, name: name, reset: o.reset, handlers: map[string][]recordHandler{}}
	app.inlines = append(app.inlines, p)
	return p
}

func (p *Inline) on(streamType string, h recordHandler) {
	p.app.register("adding a handler to " + p.name)
	wrapped := func(ctx context.Context, tx *sql.Tx, r store.Record) error {
		if err := h(ctx, tx, r); err != nil {
			return fmt.Errorf("projection %s at %s version %d: %w", p.name, r.Stream, r.Version, err)
		}
		return nil
	}
	p.handlers[streamType] = append(p.handlers[streamType], wrapped)
	p.app.inline[streamType] = append(p.app.inline[streamType], wrapped)
}

// Rebuild empties the projection's tables with its WithReset and applies
// every event of its stream types again, in one transaction: commands wait
// until it ends, and queries read the old tables until then. Use it after
// changing what the projection writes.
func (p *Inline) Rebuild(ctx context.Context) error {
	if p.reset == nil {
		return errNoReset(p.name)
	}
	types := make([]string, 0, len(p.handlers))
	for typ := range p.handlers {
		types = append(types, typ)
	}
	err := p.app.engine.Store.Replay(ctx, types, p.reset, func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		for _, r := range records {
			for _, h := range p.handlers[r.Stream.Type] {
				if err := h(ctx, tx, r); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Background is a projection applied by Run after the command, in global
// order; its tables may lag.
type Background struct {
	app      *App
	name     string
	reset    func(ctx context.Context, tx *sql.Tx) error
	handlers map[string][]recordHandler
	// resume restarts the projection in this process after it stopped.
	resume chan struct{}

	mu sync.Mutex
	// err is why the projection stopped in this process.
	err error
	// retrying is the failure the projection is retrying: the database's,
	// or its handler's Unavailable.
	retrying error
}

func (*Background) follower() {}

// NewBackground registers a background projection.
func NewBackground(app *App, name string, opts ...ProjectionOption) *Background {
	app.addProjection(name)
	o := projectionOpts(opts)
	app.addSchema(name, o.schema)
	b := &Background{app: app, name: name, reset: o.reset, handlers: map[string][]recordHandler{},
		resume: make(chan struct{}, 1)}
	app.background = append(app.background, b)
	return b
}

func (p *Background) on(streamType string, h recordHandler) {
	p.app.register("adding a handler to " + p.name)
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

// retryingErr returns the failure the projection is retrying in this
// process, or nil.
func (p *Background) retryingErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.retrying
}

// Err returns why the projection stopped in this process, or nil.
func (p *Background) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// run projects until ctx ends. A stopped projection records its failure
// and waits until it is resumed, here or in another process.
func (p *Background) run(ctx context.Context) {
	rep := &reporter{store: p.app.engine.Store, name: p.name}
	for {
		var stopped store.Failure
		var recorded bool
		var resumed <-chan struct{}
		p.app.engine.Project(ctx, p.name, p.apply, func(failing uint64, err error) {
			// Taken first, so that a resume after the failure is recorded
			// is not missed.
			resumed = p.app.engine.Resumed()
			// Recorded before Err reports it, so that Status shows it then.
			stopped, recorded = rep.report(ctx, failing, err, true)
			p.mu.Lock()
			defer p.mu.Unlock()
			p.err = err
			p.retrying = nil
		}, func(failing uint64, err error) {
			p.mu.Lock()
			p.retrying = err
			p.mu.Unlock()
			if err == nil {
				rep.passed()
			} else {
				rep.report(ctx, failing, err, false)
			}
		})
		p.mu.Lock()
		p.retrying = nil // not retrying once it stopped, or ctx ended
		p.mu.Unlock()
		// Nothing recorded, though the database answered: another process
		// passed the event, or reset the projection, meanwhile.
		// It goes on after a pause, so that a failure the database keeps
		// refusing does not spin.
		if passed := recorded && stopped.Name == ""; passed {
			if !engine.Sleep(ctx, restartAfter) {
				return
			}
		} else if !p.awaitResume(ctx, stopped, resumed) {
			return
		}
		rep.passed()
		p.mu.Lock()
		p.err = nil
		select {
		case <-p.resume: // resumed here too
		default:
		}
		p.mu.Unlock()
	}
}

// awaitResume waits until the projection's failure in the database is no
// longer the one it stopped with (Resume, SkipFailed or Rebuild, in any
// process, or another process passing the event), checking whenever
// resumed is closed or the next is, and every reportEvery. It reports
// false if ctx ends first.
func (p *Background) awaitResume(ctx context.Context, stopped store.Failure, resumed <-chan struct{}) bool {
	tick := time.NewTicker(reportEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-p.resume:
			return true
		case <-resumed:
		case <-tick.C:
		}
		resumed = p.app.engine.Resumed()
		if p.resumedFrom(ctx, stopped) {
			return true
		}
	}
}

// resumedFrom reports whether the projection's failure in the database is
// gone or another than stopped: a process that stops on the same event
// again keeps the failure's Since, and one resumed in between does not.
func (p *Background) resumedFrom(ctx context.Context, stopped store.Failure) bool {
	failures, err := p.app.engine.Store.Failures(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: reading a stopped projection's failure failed", "projection", p.name, "err", err)
		}
		return false
	}
	for _, f := range failures {
		if f.Name == p.name {
			return !f.Stopped || f.Position != stopped.Position || !f.Since.Equal(stopped.Since)
		}
	}
	return true
}

func (p *Background) apply(ctx context.Context, tx *sql.Tx, records []store.Record) error {
	for i, r := range records {
		if err := p.project(ctx, tx, r); err != nil {
			return engine.ApplyError{Index: i, Position: r.Position, Err: fmt.Errorf("projection %s at position %d (%s version %d): %w", p.name, r.Position, r.Stream, r.Version, err)}
		}
	}
	return nil
}

// Resume restarts the projection after it stopped on an event, in every
// process running it, e.g. once the code that failed is fixed or what it
// needed is in place. It is FailedPrecondition when the projection has not
// stopped. The requests (AdminService.ListRequests) list it as done by
// ctx's actor (WithActor).
func (p *Background) Resume(ctx context.Context) error {
	err := p.app.engine.Store.Resume(ctx, p.name, ActorFrom(ctx))
	switch {
	case errors.Is(err, store.ErrNotStopped):
		// Stopped here without its failure recorded (the database
		// failing then): resumed here alone.
		if p.resumeHere() {
			return nil
		}
		return connect.Errorf(connect.CodeFailedPrecondition, "projection %s has not stopped", p.name)
	case err != nil:
		return engine.Failure(err)
	}
	p.resumeHere()
	return nil
}

// resumeHere restarts the projection in this process at once, if it
// stopped here, rather than when the notice arrives. It reports whether it
// had stopped here.
func (p *Background) resumeHere() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		return false
	}
	p.err = nil
	select {
	case p.resume <- struct{}{}:
	default:
	}
	return true
}

// SkipFailed gives up on the event the projection fails on, stopped on it
// or retrying it: it records it as skipped (Skipped lists it, Retry
// applies it later) and goes on after it, in every process running it. It
// is FailedPrecondition when the projection does not fail on an event.
// The requests list it as Resume's are.
func (p *Background) SkipFailed(ctx context.Context) error {
	return p.skipFailed(ctx, 0)
}

// skipFailed is SkipFailed for the event at the position, or for any when
// it is 0.
func (p *Background) skipFailed(ctx context.Context, position uint64) error {
	err := p.app.engine.Store.SkipFailed(ctx, p.name, position, ActorFrom(ctx))
	if err != nil {
		return skipFailedErr(err, "projection "+p.name, position)
	}
	p.app.engine.Advanced()
	p.resumeHere()
	return nil
}

// Rebuild empties the projection's tables with its WithReset and makes it
// start over from the first event; queries see the tables fill up again,
// and Await waits for them. It also resumes a stopped projection, in
// every process running it. Use it
// after changing what the projection writes. To keep serving the old
// tables while new ones are built, register the new code as another
// projection with tables of its own instead, and switch queries to it once
// it has caught up (Status).
func (p *Background) Rebuild(ctx context.Context) error {
	if p.reset == nil {
		return errNoReset(p.name)
	}
	if err := p.app.engine.Store.Reset(ctx, p.name, p.reset); err != nil {
		return engine.Failure(err)
	}
	p.resumeHere()
	return nil
}

// Skipped returns the events the projection gave up on (SkipFailed).
func (p *Background) Skipped(ctx context.Context) ([]Skipped, error) {
	return skipped(ctx, p.app, p.name)
}

// Retry applies an event the projection gave up on, now, and forgets that
// it did when it succeeds. It is NotFound when the event was not skipped.
func (p *Background) Retry(ctx context.Context, position uint64) error {
	return retry(ctx, p.app, p.name, position, func(ctx context.Context, tx *sql.Tx, r store.Record) error {
		if err := p.project(ctx, tx, r); err != nil {
			return engine.ApplyError{Position: r.Position, Err: err}
		}
		return nil
	})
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

// Skipped is an event a background projection or a reactor gave up on.
type Skipped struct {
	Position   uint64
	Error      string
	RecordedAt time.Time
}

func skipped(ctx context.Context, app *App, name string) ([]Skipped, error) {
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

// skipFailedErr is the error of skipping what the named projection or
// reactor partition fails on, at the position or any when it is 0.
func skipFailedErr(err error, name string, position uint64) error {
	switch {
	case errors.Is(err, store.ErrNotFailing) && position != 0:
		return connect.Errorf(connect.CodeFailedPrecondition, "%s does not fail on the event at %d", name, position).WithCause(err)
	case errors.Is(err, store.ErrNotFailing):
		return connect.Errorf(connect.CodeFailedPrecondition, "%s does not fail on an event", name).WithCause(err)
	}
	return engine.Failure(err)
}

// notSkipped is the NotFound error of Retry for an event that was not
// skipped; it wraps store.ErrNotSkipped.
func notSkipped(name string, position uint64) error {
	return connect.NewError(connect.CodeNotFound, fmt.Sprintf("%s did not skip the event at %d", name, position)).WithCause(store.ErrNotSkipped)
}

// retryFailed is the error of Retry for a handler failing on the event
// again: Canceled or DeadlineExceeded when its context ended, Unavailable
// when the handler says it is temporary, otherwise FailedPrecondition.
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

// retry applies a skipped event with apply, which returns the handler's
// error as an engine.ApplyError.
func retry(ctx context.Context, app *App, name string, position uint64, apply func(context.Context, *sql.Tx, store.Record) error) error {
	err := app.engine.Store.Retry(ctx, name, position, apply)
	switch {
	case err == nil:
		app.engine.Advanced()
		return nil
	case errors.Is(err, store.ErrNotSkipped):
		return notSkipped(name, position)
	case errors.As(err, new(engine.ApplyError)):
		return retryFailed(err)
	default:
		return engine.Failure(err)
	}
}
