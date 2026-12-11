package urdr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// Envelope is a stored event together with its stream, version, timestamp,
// and metadata. Its place in the log is Key.
type Envelope[E proto.Message] struct {
	Type       string
	ID         string
	Version    uint64
	RecordedAt time.Time
	Metadata   Metadata
	Event      E

	key store.EventKey
	// unconfirmed is set by Key in the handler of an inline projection that
	// runs before its event has a key.
	unconfirmed *atomic.Bool
}

// Key returns the event's key in the sharded log, "<shard>:<seq>".
//
// An inline projection's handler usually runs before the command's events
// are appended, so that what it executes travels with them; a handler that
// asks for the key runs in the append's transaction instead, after the
// events have their keys, at the cost of one more round trip.
func (e Envelope[E]) Key() store.EventKey {
	if e.unconfirmed != nil {
		e.unconfirmed.Store(true)
	}
	return e.key
}

// WithKey returns e with the given key, for a test that makes an event.
func (e Envelope[E]) WithKey(key store.EventKey) Envelope[E] {
	e.key, e.unconfirmed = key, nil
	return e
}

// IdempotencyKey derives a deterministic UUID for one external side effect
// from the event's natural identity (run, stream, version, effect).
func (e Envelope[E]) IdempotencyKey(effect string) string {
	return idempotency.Key(e.Metadata.RunID, e.Type, e.ID, e.Version, effect)
}

func envelope[E proto.Message](r store.Record, e E) Envelope[E] {
	return Envelope[E]{
		Type:       r.Stream.Type,
		ID:         r.Stream.ID,
		Version:    r.Version,
		key:        r.Key(),
		RecordedAt: r.RecordedAt,
		Metadata:   metadataOf(r.Metadata),
		Event:      e,
	}
}

// unconfirmedKey is the context key of the flag an inline callback called
// before its append is confirmed sets when a handler asks for an event's key.
type unconfirmedKey struct{}

// envelopeIn is envelope for a handler that may run before r has its key.
func envelopeIn[E proto.Message](ctx context.Context, r store.Record, e E) Envelope[E] {
	env := envelope(r, e)
	if r.Seq == 0 {
		env.unconfirmed, _ = ctx.Value(unconfirmedKey{}).(*atomic.Bool)
	}
	return env
}

// Projection is an Inline or Background raw SQL projection.
type Projection interface {
	on(streamType string, h handler)
}

// On registers a per-event raw SQL handler on projection p.
func On[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, tx store.Tx, e Envelope[E]) error) {
	p.on(stream.typ, handler{apply: func(ctx context.Context, tx store.Tx, records []store.Record) error {
		e, err := stream.decode(records[0])
		if err != nil {
			return err
		}
		return fn(ctx, tx, envelopeIn(ctx, records[0], e))
	}})
}

// OnBatch registers a batched raw SQL handler on projection p.
func OnBatch[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, tx store.Tx, es []Envelope[E]) error) {
	p.on(stream.typ, handler{batch: true, apply: func(ctx context.Context, tx store.Tx, records []store.Record) error {
		es := make([]Envelope[E], len(records))
		for i, r := range records {
			e, err := stream.decode(r)
			if err != nil {
				return fmt.Errorf("at %s: %w", r.Key(), err)
			}
			es[i] = envelopeIn(ctx, r, e)
		}
		return fn(ctx, tx, es)
	}})
}

type handler struct {
	apply func(ctx context.Context, tx store.Tx, records []store.Record) error
	batch bool
}

type handlers map[string][]handler

func (hs handlers) add(projection, streamType string, h handler) {
	if have := hs[streamType]; len(have) > 0 && have[0].batch != h.batch {
		panic(fmt.Sprintf("urdr: projection %s has both OnBatch and On or OnEvent handlers for %s", projection, streamType))
	}
	hs[streamType] = append(hs[streamType], h)
}

func (hs handlers) runs(records []store.Record) iter.Seq2[int, []store.Record] {
	return func(yield func(int, []store.Record) bool) {
		for i := 0; i < len(records); {
			r := records[i]
			h := hs[r.Stream.Type]
			if len(h) == 0 {
				i++
				continue
			}
			if !h[0].batch {
				if !yield(i, records[i:i+1]) {
					return
				}
				i++
				continue
			}
			run := []store.Record{r}
			j := i + 1
			for ; j < len(records); j++ {
				t := records[j].Stream.Type
				if t == r.Stream.Type {
					run = append(run, records[j])
				} else if len(hs[t]) > 0 {
					break
				}
			}
			if !yield(i, run) {
				return
			}
			i = j
		}
	}
}

func (hs handlers) apply(ctx context.Context, tx store.Tx, run []store.Record) error {
	for _, h := range hs[run[0].Stream.Type] {
		if err := h.apply(ctx, tx, run); err != nil {
			return err
		}
	}
	return nil
}

// OnEvent registers a raw SQL handler for one event case of stream.
func OnEvent[S State[S, E], E, V proto.Message](p Projection, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, tx store.Tx, e Envelope[E], event V) error) {
	On(p, stream, func(ctx context.Context, tx store.Tx, e Envelope[E]) error {
		if v := get(e.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, tx, e, v)
		}
		return nil
	})
}

// ProjectionOption configures an Inline or Background raw SQL projection.
type ProjectionOption func(*projectionOptions)

type projectionOptions struct {
	reset     func(ctx context.Context, tx store.Tx) error
	schema    string
	tables    []string
	version   int64
	versioned bool
	workers   int
}

// WithSchema declares the DDL creating the projection's tables and their names.
func WithSchema(ddl string, tables ...string) ProjectionOption {
	return func(o *projectionOptions) { o.schema, o.tables = ddl, tables }
}

// WithReset supplies a callback to empty tables managed outside WithSchema.
func WithReset(reset func(ctx context.Context, tx store.Tx) error) ProjectionOption {
	return func(o *projectionOptions) { o.reset = reset }
}

// WithVersion sets the schema version of the projection's SQL tables.
func WithVersion(n int) ProjectionOption {
	return func(o *projectionOptions) { o.version, o.versioned = int64(n), true }
}

// WithProjectionWorkers sets the number of shard worker groups for a
// Background SQL projection (default min(shards, 8); use 1 for SingleWriter).
func WithProjectionWorkers(n int) ProjectionOption {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithProjectionWorkers(%d) must be >= 1", n))
	}
	return func(o *projectionOptions) { o.workers = n }
}

// SingleWriter runs a Background SQL projection with 1 shard worker group so
// tables with cross-shard invariants are written sequentially.
func SingleWriter() ProjectionOption {
	return WithProjectionWorkers(1)
}

func projectionOpts(name string, opts []ProjectionOption) projectionOptions {
	var o projectionOptions
	for _, opt := range opts {
		opt(&o)
	}
	switch {
	case o.version < 0:
		panic(fmt.Sprintf("urdr: projection %s: WithVersion(%d) is negative", name, o.version))
	case o.schema != "" && len(o.tables) == 0:
		panic(fmt.Sprintf("urdr: projection %s: WithSchema names no table", name))
	case o.schema == "" && len(o.tables) > 0:
		panic(fmt.Sprintf("urdr: projection %s: WithSchema has no SQL", name))
	case o.schema != "" && o.reset != nil:
		panic(fmt.Sprintf("urdr: projection %s: WithSchema already empties its tables; WithReset is for tables made elsewhere", name))
	case o.versioned && o.schema == "" && o.reset == nil:
		panic(fmt.Sprintf("urdr: projection %s: WithVersion needs WithSchema or WithReset to empty its tables", name))
	}
	for _, t := range o.tables {
		if strings.TrimSpace(t) == "" {
			panic(fmt.Sprintf("urdr: projection %s: WithSchema names an empty table", name))
		}
	}
	return o
}

type tables struct {
	app       *App
	name      string
	reset     func(ctx context.Context, tx store.Tx) error
	names     []string
	versioned bool
	version   store.ProjectionVersion
}

func newTables(app *App, name string, o projectionOptions) *tables {
	t := &tables{
		app:       app,
		name:      name,
		reset:     o.reset,
		versioned: o.schema != "" || o.versioned,
		version:   store.ProjectionVersion{Version: o.version},
	}
	if o.schema != "" {
		h := sha256.New()
		h.Write([]byte(o.schema))
		for _, tbl := range o.tables {
			h.Write([]byte{0})
			h.Write([]byte(tbl))
		}
		t.version.Digest = hex.EncodeToString(h.Sum(nil))
		t.names = o.tables
		t.reset = func(ctx context.Context, tx store.Tx) error {
			for i := len(o.tables) - 1; i >= 0; i-- {
				if err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+o.tables[i]); err != nil {
					return fmt.Errorf("drop %s: %w", o.tables[i], err)
				}
			}
			if err := tx.Exec(ctx, o.schema); err != nil {
				return fmt.Errorf("schema: %w", err)
			}
			return nil
		}
	}
	return t
}

var errBuilt = errors.New("built")

func (t *tables) check(recorded store.ProjectionVersion) error {
	switch {
	case recorded.Version > t.version.Version:
		return fmt.Errorf("the database holds version %d of its tables, newer than this application's %d; raise WithVersion to roll back",
			recorded.Version, t.version.Version)
	case recorded.Version == t.version.Version && recorded.Digest != t.version.Digest:
		return fmt.Errorf("its WithSchema changed but its WithVersion (%d) did not; raise WithVersion to recreate its tables",
			t.version.Version)
	}
	return nil
}

func (t *tables) stale(ctx context.Context, tx store.Tx) (bool, error) {
	recorded, ok, err := t.app.engine.Store.ProjectionVersion(ctx, tx, t.name)
	if err != nil {
		return false, err
	}
	return t.staleAt(recorded, ok)
}

// staleAt reports whether the tables are to be built, given the version
// recorded for them, if one is.
func (t *tables) staleAt(recorded store.ProjectionVersion, ok bool) (bool, error) {
	if !ok {
		return true, nil
	}
	if err := t.check(recorded); err != nil {
		return false, err
	}
	return recorded.Version < t.version.Version, nil
}

func (t *tables) build(ctx context.Context, tx store.Tx) error {
	recorded, ok, err := t.app.engine.Store.ProjectionVersion(ctx, tx, t.name)
	if err != nil {
		return err
	}
	if ok {
		if err := t.check(recorded); err != nil {
			return err
		}
		if recorded == t.version {
			return errBuilt
		}
	}
	if err := t.reset(ctx, tx); err != nil {
		return err
	}
	return t.app.engine.Store.SetProjectionVersion(ctx, tx, t.name, t.version)
}

func (t *tables) current(ctx context.Context, tx store.Tx) error {
	if !t.versioned {
		return nil
	}
	recorded, ok, err := t.app.engine.Store.ProjectionVersion(ctx, tx, t.name)
	switch {
	case err != nil:
		return err
	case !ok:
		return t.holds(nil)
	}
	return t.holds(&recorded)
}

func (t *tables) holds(recorded *store.ProjectionVersion) error {
	switch {
	case !t.versioned:
		return nil
	case recorded == nil:
		return outdated{name: t.name, missing: true, version: t.version.Version}
	case *recorded != t.version:
		return outdated{name: t.name, recorded: recorded.Version, version: t.version.Version}
	}
	return nil
}

type outdated struct {
	name              string
	missing           bool
	recorded, version int64
}

func (e outdated) Error() string {
	switch {
	case e.missing:
		return fmt.Sprintf("projection %s: its tables were not created: run App.Migrate", e.name)
	case e.recorded == e.version:
		return fmt.Sprintf("projection %s: the database holds another schema of its version %d than this process's", e.name, e.version)
	}
	return fmt.Sprintf("projection %s: the database holds version %d of its tables, not this process's %d", e.name, e.recorded, e.version)
}

func rebuildFailure(err error) error {
	if errors.As(err, new(outdated)) {
		return connect.NewError(connect.CodeFailedPrecondition, err.Error()).WithCause(err)
	}
	return engine.Failure(err)
}

func errNoReset(name string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "projection %s has no WithSchema or WithReset to rebuild with", name)
}

// Inline is a raw SQL projection applied inside the command's transaction.
type Inline struct {
	app      *App
	name     string
	tables   *tables
	handlers handlers
}

// NewInline registers an inline raw SQL projection.
func NewInline(app *App, name string, opts ...ProjectionOption) *Inline {
	app.addProjection(name)
	p := &Inline{app: app, name: name, tables: newTables(app, name, projectionOpts(name, opts)), handlers: handlers{}}
	app.inlines = append(app.inlines, p)
	if p.tables.versioned {
		app.versioned = append(app.versioned, p)
	}
	return p
}

func (p *Inline) on(streamType string, h handler) {
	p.app.register("adding a handler to " + p.name)
	p.handlers.add(p.name, streamType, h)
}

func (p *Inline) apply(ctx context.Context, tx store.Tx, records []store.Record) error {
	for _, run := range p.handlers.runs(records) {
		if err := p.handlers.apply(ctx, tx, run); err != nil {
			return fmt.Errorf("projection %s at %s version %d: %w", p.name, run[0].Stream, run[0].Version, err)
		}
	}
	return nil
}

// Rebuild drops/empties the inline SQL projection's tables and replays all events.
func (p *Inline) Rebuild(ctx context.Context) error {
	if p.tables.reset == nil {
		return errNoReset(p.name)
	}
	if err := p.replay(ctx, func(ctx context.Context, tx store.Tx) error {
		if err := p.tables.current(ctx, tx); err != nil {
			return err
		}
		return p.tables.reset(ctx, tx)
	}); err != nil {
		return rebuildFailure(err)
	}
	return nil
}

func (p *Inline) build(ctx context.Context) error {
	return p.replay(ctx, p.tables.build)
}

func (p *Inline) projectionTables() *tables { return p.tables }

func (p *Inline) replay(ctx context.Context, reset func(context.Context, store.Tx) error) error {
	types := make([]string, 0, len(p.handlers))
	for typ := range p.handlers {
		types = append(types, typ)
	}
	ctx, end := p.app.telemetry.start(ctx, "urdr.rebuild "+p.name, attribute.String("urdr.projection", p.name))
	err := p.app.engine.Store.Replay(ctx, p.name, types, nil, reset, p.apply)
	end(built(err))
	return err
}

func built(err error) error {
	if errors.Is(err, errBuilt) {
		return nil
	}
	return err
}

// Background is a raw SQL projection applied asynchronously per shard.
type Background struct {
	app      *App
	name     string
	tables   *tables
	handlers handlers
	workers  int

	mu       sync.Mutex
	err      error
	retrying error
}

func (*Background) follower() {}

// NewBackground registers a background raw SQL projection. What its
// handlers give tx.Exec in a round is sent with the round's checkpoint and
// COMMIT; a round with a statement that fails is run once more with each
// statement sent as it is executed, so a handler can run twice for an event.
func NewBackground(app *App, name string, opts ...ProjectionOption) *Background {
	app.addProjection(name)
	o := projectionOpts(name, opts)
	workers := o.workers
	if workers == 0 {
		workers = app.defaultWorkers()
	}
	b := &Background{
		app:      app,
		name:     name,
		tables:   newTables(app, name, o),
		handlers: handlers{},
		workers:  workers,
	}
	app.background = append(app.background, b)
	if b.tables.versioned {
		app.versioned = append(app.versioned, b)
	}
	return b
}

func (p *Background) on(streamType string, h handler) {
	p.app.register("adding a handler to " + p.name)
	p.handlers.add(p.name, streamType, h)
}

// Await waits until the projection has applied every shard/seq in token.
func (p *Background) Await(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	err := p.app.engine.Await(ctx, p.name, token, p.Err)
	switch {
	case err == nil || errors.Is(err, ctx.Err()) || connect.CodeOf(err) == connect.CodeInvalidArgument:
		return err
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.Errorf(connect.CodeInvalidArgument, "no event for token %q", token)
	default:
		return engine.Failure(err)
	}
}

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

func (p *Background) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var retired sync.Once
	apply := func(ctx context.Context, tx store.Tx, records []store.Record, version *store.ProjectionVersion) error {
		err := p.apply(ctx, tx, records, version)
		var old outdated
		if errors.As(err, &old) && !old.missing && old.recorded >= old.version {
			// A newer schema (or a changed digest at this version) cannot be served
			// by this process. Withdraw every group rather than reserve work forever.
			retired.Do(func() {
				slog.WarnContext(ctx, "urdr: retiring obsolete projection worker", "projection", p.name, "err", err)
				cancel()
			})
		}
		return err
	}
	rep := &reporter{store: p.app.engine.Store, telemetry: p.app.telemetry, name: p.name, who: tracing.Projection(p.name)}
	p.app.engine.Project(ctx, p.name, p.workers, p.tables.versioned, apply,
		func(failing store.EventKey, err error) {
			rep.report(ctx, failing, err, true)
			p.mu.Lock()
			p.err = err
			p.retrying = nil
			p.mu.Unlock()
		},
		func(failing store.EventKey, err error) {
			p.mu.Lock()
			p.retrying = err
			if err == nil {
				p.err = nil
			}
			p.mu.Unlock()
			if err == nil {
				rep.passed(failing.Shard)
			} else {
				rep.report(ctx, failing, err, false)
			}
		},
		nil,
	)
}

func (p *Background) apply(ctx context.Context, tx store.Tx, records []store.Record, version *store.ProjectionVersion) error {
	if err := p.tables.holds(version); err != nil {
		return err
	}
	for i, run := range p.handlers.runs(records) {
		if err := p.project(ctx, tx, run); err != nil {
			r := run[0]
			ae := engine.ApplyError{Index: i, Key: r.Key(), Err: fmt.Errorf("projection %s at %s (%s version %d): %w", p.name, r.Key(), r.Stream, r.Version, err)}
			if len(run) > 1 {
				last := run[len(run)-1].Key()
				ae.Run = slices.IndexFunc(records[i:], func(rec store.Record) bool { return rec.Key() == last }) + 1
				ae.Err = fmt.Errorf("projection %s at a run of %d events from %s (%s version %d): %w", p.name, len(run), r.Key(), r.Stream, r.Version, err)
			}
			return ae
		}
	}
	return nil
}

// Resume restarts stopped shards of the projection across all processes.
func (p *Background) Resume(ctx context.Context) error {
	ctx, end := p.app.telemetry.start(ctx, "urdr.resume "+p.name, attribute.String("urdr.projection", p.name))
	err := p.app.engine.Store.Resume(ctx, p.name, ActorFrom(ctx))
	if errors.Is(err, store.ErrNotStopped) {
		end(nil)
	} else {
		end(err)
	}
	switch {
	case errors.Is(err, store.ErrNotStopped):
		if p.clearErr() {
			return nil
		}
		return connect.Errorf(connect.CodeFailedPrecondition, "projection %s has not stopped", p.name)
	case err != nil:
		return engine.Failure(err)
	}
	p.clearErr()
	return nil
}

func (p *Background) clearErr() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		return false
	}
	p.err = nil
	return true
}

// SkipFailed skips the failing event on the first failing shard of p.
func (p *Background) SkipFailed(ctx context.Context) error {
	return p.skipFailed(ctx, store.EventKey{})
}

func (p *Background) skipFailed(ctx context.Context, key store.EventKey) error {
	ctx, end := p.app.telemetry.start(ctx, "urdr.skip "+p.name, attribute.String("urdr.projection", p.name), eventKeyAttr(key))
	err := p.app.engine.Store.SkipFailed(ctx, p.name, key, ActorFrom(ctx))
	end(err)
	if err != nil {
		return skipFailedErr(err, "projection "+p.name, key)
	}
	p.app.engine.Advanced()
	p.clearErr()
	return nil
}

// Rebuild drops/empties p's tables and resets all shard cursors to 0.
func (p *Background) Rebuild(ctx context.Context) error {
	if p.tables.reset == nil {
		return errNoReset(p.name)
	}
	err := p.reset(ctx, func(ctx context.Context, tx store.Tx) error {
		if err := p.tables.current(ctx, tx); err != nil {
			return err
		}
		return p.tables.reset(ctx, tx)
	})
	if err != nil {
		return rebuildFailure(err)
	}
	p.clearErr()
	return nil
}

func (p *Background) build(ctx context.Context) error {
	if err := p.reset(ctx, p.tables.build); err != nil {
		return err
	}
	p.clearErr()
	return nil
}

func (p *Background) reset(ctx context.Context, reset func(context.Context, store.Tx) error) error {
	ctx, end := p.app.telemetry.start(ctx, "urdr.rebuild "+p.name, attribute.String("urdr.projection", p.name))
	err := p.app.engine.Store.Reset(ctx, p.name, nil, reset)
	end(built(err))
	return err
}

func (p *Background) projectionTables() *tables { return p.tables }

// Skipped returns events p gave up on.
func (p *Background) Skipped(ctx context.Context) ([]Skipped, error) {
	return skipped(ctx, p.app, p.name)
}

// Retry applies a skipped event again.
func (p *Background) Retry(ctx context.Context, key store.EventKey) error {
	return retry(ctx, p.app, p.name, key, func(ctx context.Context, tx store.Tx, r store.Record) error {
		if err := p.tables.current(ctx, tx); errors.As(err, new(outdated)) {
			return engine.ApplyError{Key: r.Key(), Err: err}
		} else if err != nil {
			return err
		}
		if len(p.handlers[r.Stream.Type]) == 0 {
			return nil
		}
		if err := p.project(ctx, tx, []store.Record{r}); err != nil {
			return engine.ApplyError{Key: r.Key(), Err: err}
		}
		return nil
	})
}

func (p *Background) project(ctx context.Context, tx store.Tx, run []store.Record) (err error) {
	r := run[0]
	attrs := []attribute.KeyValue{
		attribute.String("urdr.projection", p.name),
		streamAttr(r.Stream.String()),
		eventAttr(r),
		eventKeyAttr(r.Key()),
	}
	var links []trace.Link
	if len(run) > 1 {
		attrs = append(attrs, attribute.Int("urdr.events", len(run)))
		seen := map[string]bool{r.TraceContext: true}
		for _, o := range run[1:] {
			if seen[o.TraceContext] {
				continue
			}
			seen[o.TraceContext] = true
			if sc := remote(o.TraceContext); sc.IsValid() {
				links = append(links, trace.Link{SpanContext: sc})
			}
		}
	}
	t := p.app.telemetry
	ctx, round := continuing(ctx, r.TraceContext)
	ctx, span := t.tracer.Start(ctx, "urdr.project "+p.name, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attrs...), trace.WithLinks(append(links, round...)...))
	defer func() {
		if err != nil {
			fail(span, err)
		} else {
			t.applied.Add(ctx, int64(len(run)), metric.WithAttributes(attribute.String("urdr.projection", p.name)))
		}
		span.End()
	}()
	return p.handlers.apply(ctx, tx, run)
}

// Skipped is an event a background projection, view, or reactor gave up on.
type Skipped struct {
	Key        store.EventKey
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

func retry(ctx context.Context, app *App, name string, key store.EventKey, apply func(context.Context, store.Tx, store.Record) error) error {
	ctx, end := app.telemetry.start(ctx, "urdr.retry "+name, attribute.String("urdr.projection", name), eventKeyAttr(key))
	err := app.engine.Store.Retry(ctx, name, key, apply)
	end(err)
	switch {
	case err == nil:
		app.engine.Advanced()
		return nil
	case errors.Is(err, store.ErrNotSkipped):
		return notSkipped(name, key)
	case errors.As(err, new(engine.ApplyError)):
		return retryFailed(err)
	default:
		return engine.Failure(err)
	}
}
