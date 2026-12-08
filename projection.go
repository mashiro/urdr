package urdr

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"sync"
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
	on(streamType string, h handler)
}

// Writes are the statements a projection's handler queues with Exec. They
// run once the handler has returned, in order, in the transaction that
// applies the events: for an inline projection, the command's, where
// store/postgres sends them with the events in one round trip, unless a
// handler of the command's needs the transaction (OnTx) or the command
// runs with ExecuteWith.
type Writes struct {
	stmts []store.Statement
	// projection, stream and version name where an inline statement came
	// from without allocating a closure per command.
	projection string
	stream     store.StreamRef
	version    uint64
	// fail makes a statement's error the projection's, naming where it
	// failed; nil when projection/stream/version suffice or when the
	// statements run in the handler's transaction.
	fail func(error) error
}

// Exec queues a statement: SQL in the application's dialect, with its
// arguments as database/sql takes them. A statement that fails fails the
// handler, as its error would.
func (w *Writes) Exec(query string, args ...any) {
	w.stmts = append(w.stmts, store.Statement{
		Query:      query,
		Args:       args,
		Projection: w.projection,
		Stream:     w.stream,
		Version:    w.version,
		Fail:       w.fail,
	})
}

// On makes the projection apply the stream type's events with fn, one at a
// time: fn queues the statements that apply the event on w, and reads
// nothing (OnTx is for a handler that reads, or needs the transaction).
func On[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, w *Writes, e Envelope[E]) error) {
	p.on(stream.typ, handler{queue: func(ctx context.Context, w *Writes, records []store.Record) error {
		e, err := stream.decode(records[0])
		if err != nil {
			return err
		}
		return fn(ctx, w, envelope(records[0], e))
	}})
}

// OnTx is On for a handler that runs its statements itself, in the
// transaction that applies the event, e.g. to read what it changes. An
// inline projection's OnTx handler for a command's stream type makes the
// command's append wait for the answer of each statement before the
// next: on PostgreSQL a round trip for each, where On's statements go in
// one with the events.
func OnTx[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, tx *sql.Tx, e Envelope[E]) error) {
	p.on(stream.typ, handler{apply: func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		e, err := stream.decode(records[0])
		if err != nil {
			return err
		}
		return fn(ctx, tx, envelope(records[0], e))
	}})
}

// OnBatch makes the projection apply the stream type's events with fn,
// several at a time: each run of them the projection applies at once (a
// background projection's batch, a command's events, a rebuild's), in
// order, up to an event of another stream type the projection handles.
// It suits a projection that writes them with one statement: on
// PostgreSQL each statement a background projection runs is a round
// trip, and one writing one row per event falls behind many concurrent
// commands. fn queues the statements on w, as On's does. A projection's
// handlers for a stream type are either OnBatch's and OnBatchTx's or
// those of On, OnTx, OnEvent and OnEventTx; mixing them panics. When fn
// fails, a background projection that stops applies the run's events one
// at a time, to stop on the one fn fails on; one that retries
// (Unavailable, the database failing) retries the run, named by its first
// event.
func OnBatch[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, w *Writes, es []Envelope[E]) error) {
	p.on(stream.typ, handler{batch: true, queue: func(ctx context.Context, w *Writes, records []store.Record) error {
		es, err := envelopes(stream, records)
		if err != nil {
			return err
		}
		return fn(ctx, w, es)
	}})
}

// OnBatchTx is OnBatch for a handler that runs its statements itself, in
// the transaction, as OnTx's does.
func OnBatchTx[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, tx *sql.Tx, es []Envelope[E]) error) {
	p.on(stream.typ, handler{batch: true, apply: func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		es, err := envelopes(stream, records)
		if err != nil {
			return err
		}
		return fn(ctx, tx, es)
	}})
}

// envelopes decodes a run of the stream's records.
func envelopes[S State[S, E], E proto.Message](stream *Stream[S, E], records []store.Record) ([]Envelope[E], error) {
	es := make([]Envelope[E], len(records))
	for i, r := range records {
		e, err := stream.decode(r)
		if err != nil {
			return nil, fmt.Errorf("at position %d: %w", r.Position, err)
		}
		es[i] = envelope(r, e)
	}
	return es, nil
}

// handler applies stored events of one stream type to a projection: one
// (On's), or a run of them (OnBatch's). It either queues statements
// (queue) or runs them in the transaction (apply).
type handler struct {
	queue func(ctx context.Context, w *Writes, records []store.Record) error
	apply func(ctx context.Context, tx *sql.Tx, records []store.Record) error
	batch bool
}

// handlers are a projection's handlers, by stream type, in the order they
// were registered.
type handlers map[string][]handler

func (hs handlers) add(projection, streamType string, h handler) {
	if have := hs[streamType]; len(have) > 0 && have[0].batch != h.batch {
		panic(fmt.Sprintf("urdr: projection %s has both OnBatch or OnBatchTx and other handlers for %s", projection, streamType))
	}
	hs[streamType] = append(hs[streamType], h)
}

// queued reports whether every handler of the stream type queues its
// statements.
func (hs handlers) queued(streamType string) bool {
	for _, h := range hs[streamType] {
		if h.queue == nil {
			return false
		}
	}
	return true
}

// runs yields what the handlers apply at once, with the index of its
// first record: each record of a stream type with On's handlers alone,
// and the records of one with OnBatch's together up to a record of
// another stream type with handlers. Records of stream types without
// handlers are left out.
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
			var run []store.Record
			contiguous := true
			j := i + 1
			for ; j < len(records); j++ {
				t := records[j].Stream.Type
				if t == r.Stream.Type {
					if !contiguous {
						run = append(run, records[j])
					}
				} else if len(hs[t]) > 0 {
					break
				} else if contiguous {
					contiguous = false
					run = make([]store.Record, j-i, len(records)-i)
					copy(run, records[i:j])
				}
			}
			if contiguous {
				run = records[i:j]
			}
			if !yield(i, run) {
				return
			}
			i = j
		}
	}
}

// apply runs the handlers of a run's stream type on it in the
// transaction, each queued handler's statements once it has returned.
func (hs handlers) apply(ctx context.Context, tx *sql.Tx, run []store.Record) error {
	for _, h := range hs[run[0].Stream.Type] {
		if h.apply != nil {
			if err := h.apply(ctx, tx, run); err != nil {
				return err
			}
			continue
		}
		var w Writes
		if err := h.queue(ctx, &w, run); err != nil {
			return err
		}
		if err := store.Exec(ctx, tx, w.stmts); err != nil {
			return err
		}
	}
	return nil
}

// allQueued reports whether every handler, of every stream type, queues
// its statements.
func (hs handlers) allQueued() bool {
	for t := range hs {
		if !hs.queued(t) {
			return false
		}
	}
	return true
}

// queue runs the handlers of a run's stream type on it, which all queue
// their statements, on w.
func (hs handlers) queue(ctx context.Context, w *Writes, run []store.Record) error {
	for _, h := range hs[run[0].Stream.Type] {
		if err := h.queue(ctx, w, run); err != nil {
			return err
		}
	}
	return nil
}

// OnEvent makes the projection apply one of the stream type's events with
// fn, passing the others by: get is the union's getter for that event, e.g.
// (*cartv1.CartEvent).GetItemAdded. fn queues the statements on w, as
// On's does. A projection's handlers for a stream type run in the order
// they were registered.
func OnEvent[S State[S, E], E, V proto.Message](p Projection, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, w *Writes, e Envelope[E], event V) error) {
	On(p, stream, func(ctx context.Context, w *Writes, e Envelope[E]) error {
		if v := get(e.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, w, e, v)
		}
		return nil
	})
}

// OnEventTx is OnEvent for a handler that runs its statements itself, in
// the transaction, as OnTx's does.
func OnEventTx[S State[S, E], E, V proto.Message](p Projection, stream *Stream[S, E], get func(E) V,
	fn func(ctx context.Context, tx *sql.Tx, e Envelope[E], event V) error) {
	OnTx(p, stream, func(ctx context.Context, tx *sql.Tx, e Envelope[E]) error {
		if v := get(e.Event); v.ProtoReflect().IsValid() {
			return fn(ctx, tx, e, v)
		}
		return nil
	})
}

// ProjectionOption configures a projection.
type ProjectionOption func(*projectionOptions)

type projectionOptions struct {
	reset     func(ctx context.Context, tx *sql.Tx) error
	schema    string
	tables    []string
	version   int64
	versioned bool
}

// WithSchema gives a projection the SQL that creates its tables, and the
// tables' names. App.Migrate creates them when the projection is new, and
// again when its WithVersion is raised, each time dropping the tables
// named first (in the reverse of their order, so that a table referring
// to another is named after it), so the SQL creates them from nothing
// (CREATE TABLE ...). Rebuild drops and creates them the same way. The SQL
// may hold several statements, such as the tables' indexes. Changing it
// without raising WithVersion makes App.Migrate fail.
func WithSchema(ddl string, tables ...string) ProjectionOption {
	return func(o *projectionOptions) { o.schema, o.tables = ddl, tables }
}

// WithReset gives a projection a way to empty its tables (e.g. with
// TRUNCATE), which Rebuild and a raised WithVersion run before applying
// every event again, for tables the application's own migrations create
// rather than WithSchema.
func WithReset(reset func(ctx context.Context, tx *sql.Tx) error) ProjectionOption {
	return func(o *projectionOptions) { o.reset = reset }
}

// WithVersion sets the version of what a projection's tables hold (0 by
// default). Raise it when the projection's WithSchema or its handlers
// change: App.Migrate then empties the tables (creating them again with
// WithSchema, or running WithReset) and applies every event again, inline
// in Migrate, or from the first event in the background. A version lower
// than the one the database recorded makes App.Migrate fail, and a
// process running another version than the one recorded leaves the
// background projection to the processes running that one.
func WithVersion(n int) ProjectionOption {
	return func(o *projectionOptions) { o.version, o.versioned = int64(n), true }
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

// tables is how a projection's tables are emptied, and, for one with
// WithSchema or WithVersion, which version of them it writes.
type tables struct {
	app  *App
	name string
	// reset empties the tables: drops and creates them (WithSchema), or
	// WithReset; nil when the projection cannot be rebuilt.
	reset func(ctx context.Context, tx *sql.Tx) error
	// names are the tables reset drops and creates (WithSchema's), or
	// none.
	names []string
	// versioned is whether the version is recorded and checked.
	versioned bool
	version   store.ProjectionVersion
}

func newTables(app *App, name string, o projectionOptions) *tables {
	t := &tables{app: app, name: name, reset: o.reset, versioned: o.schema != "" || o.versioned,
		version: store.ProjectionVersion{Version: o.version}}
	if o.schema != "" {
		h := sha256.New()
		h.Write([]byte(o.schema))
		for _, name := range o.tables {
			h.Write([]byte{0})
			h.Write([]byte(name))
		}
		t.version.Digest = hex.EncodeToString(h.Sum(nil))
		t.names = o.tables
		t.reset = func(ctx context.Context, tx *sql.Tx) error {
			for i := len(o.tables) - 1; i >= 0; i-- {
				if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS `+o.tables[i]); err != nil {
					return fmt.Errorf("dropping %s: %w", o.tables[i], err)
				}
			}
			if _, err := tx.ExecContext(ctx, o.schema); err != nil {
				return fmt.Errorf("schema: %w", err)
			}
			return nil
		}
	}
	return t
}

// errBuilt is what build's reset returns when another process built the
// version meanwhile, so that nothing is changed.
var errBuilt = errors.New("built")

// check compares the version the database recorded with this process's.
func (t *tables) check(recorded store.ProjectionVersion) error {
	switch {
	case recorded.Version > t.version.Version:
		return fmt.Errorf("the database holds version %d of its tables, newer than this application's %d; to go back to earlier code, give it a higher WithVersion",
			recorded.Version, t.version.Version)
	case recorded.Version == t.version.Version && recorded.Digest != t.version.Digest:
		return fmt.Errorf("its WithSchema changed but its WithVersion (%d) did not; raise WithVersion to create its tables again",
			t.version.Version)
	}
	return nil
}

// stale reports, in Migrate's transaction, whether the tables need
// building: the projection is new, or the database holds an earlier
// version. It fails for a later version, or a changed schema.
func (t *tables) stale(ctx context.Context, tx *sql.Tx) (bool, error) {
	recorded, ok, err := t.app.engine.Store.ProjectionVersion(ctx, tx, t.name)
	if err != nil || !ok {
		return !ok, err
	}
	if err := t.check(recorded); err != nil {
		return false, err
	}
	return recorded.Version < t.version.Version, nil
}

// build is reset for building the version: it empties the tables and
// records the version, unless another process recorded it meanwhile
// (errBuilt).
func (t *tables) build(ctx context.Context, tx *sql.Tx) error {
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

// current returns an outdated error, in a transaction, unless the
// database holds this process's version of the tables.
func (t *tables) current(ctx context.Context, tx *sql.Tx) error {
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

// holds returns an outdated error unless recorded, the version of the
// tables the database holds (nil for none), is this process's.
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

// outdated is holds's error for a process running another version of
// the projection than the one in the database.
type outdated struct {
	name string
	// missing is whether the database holds no version of the tables.
	missing           bool
	recorded, version int64
}

func (e outdated) Error() string {
	switch {
	case e.missing:
		return fmt.Sprintf("projection %s: its tables were not created: run App.Migrate", e.name)
	case e.recorded == e.version:
		return fmt.Sprintf("projection %s: the database holds another schema of its version %d than this process's; leaving it to the processes running that one", e.name, e.version)
	}
	return fmt.Sprintf("projection %s: the database holds version %d of its tables, not this process's %d; leaving it to the processes running that one", e.name, e.recorded, e.version)
}

// rebuildFailure is Rebuild's error: FailedPrecondition when the database
// holds another version of the tables than this process's.
func rebuildFailure(err error) error {
	if errors.As(err, new(outdated)) {
		return connect.NewError(connect.CodeFailedPrecondition, err.Error()).WithCause(err)
	}
	return engine.Failure(err)
}

// errNoReset is Rebuild's error for a projection without WithReset or
// WithSchema.
func errNoReset(name string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "projection %s has no WithSchema or WithReset to rebuild with", name)
}

// Inline is a projection applied in the command's transaction: its tables
// are current when the command returns, and its failure fails the command.
type Inline struct {
	app      *App
	name     string
	tables   *tables
	handlers handlers
}

// NewInline registers an inline projection. It panics on a name that
// another projection, a reactor or a relay has, and on one that holds a
// #, which the names of a reactor's partitions use.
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

// apply applies the records of the projection's stream types.
func (p *Inline) apply(ctx context.Context, tx *sql.Tx, records []store.Record) error {
	for _, run := range p.handlers.runs(records) {
		if err := p.handlers.apply(ctx, tx, run); err != nil {
			return p.failed(run, err)
		}
	}
	return nil
}

// queue queues on w the statements that apply the records of the
// projection's stream types, whose handlers all queue them.
func (p *Inline) queue(ctx context.Context, w *Writes, records []store.Record) error {
	if len(records) == 1 {
		hs := p.handlers[records[0].Stream.Type]
		if len(hs) == 0 {
			return nil
		}
		w.projection, w.stream, w.version = p.name, records[0].Stream, records[0].Version
		for _, h := range hs {
			if err := h.queue(ctx, w, records); err != nil {
				return p.failed(records, err)
			}
		}
		return nil
	}
	for _, run := range p.handlers.runs(records) {
		w.projection, w.stream, w.version = p.name, run[0].Stream, run[0].Version
		if err := p.handlers.queue(ctx, w, run); err != nil {
			return p.failed(run, err)
		}
	}
	return nil
}

// failed is the projection's error for a run's.
func (p *Inline) failed(run []store.Record, err error) error {
	return fmt.Errorf("projection %s at %s version %d: %w", p.name, run[0].Stream, run[0].Version, err)
}

// Rebuild empties the projection's tables (WithSchema or WithReset) and
// applies every event of its stream types again, in one transaction:
// commands wait until it ends, and so do queries of its tables on
// PostgreSQL, where emptying them locks them (SQLite's read the old tables
// until then).
// Use it after changing what the projection writes.
func (p *Inline) Rebuild(ctx context.Context) error {
	if p.tables.reset == nil {
		return errNoReset(p.name)
	}
	if err := p.replay(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := p.tables.current(ctx, tx); err != nil {
			return err
		}
		return p.tables.reset(ctx, tx)
	}); err != nil {
		return rebuildFailure(err)
	}
	return nil
}

// build creates the projection's tables in the version this process runs
// and applies every event to them, unless another process did meanwhile.
func (p *Inline) build(ctx context.Context) error {
	return p.replay(ctx, p.tables.build)
}

func (p *Inline) projectionTables() *tables { return p.tables }

// replay runs reset and applies every event of the projection's stream
// types, in one transaction.
func (p *Inline) replay(ctx context.Context, reset func(context.Context, *sql.Tx) error) error {
	types := make([]string, 0, len(p.handlers))
	for typ := range p.handlers {
		types = append(types, typ)
	}
	ctx, end := p.app.telemetry.start(ctx, "urdr.rebuild "+p.name, attribute.String("urdr.projection", p.name))
	err := p.app.engine.Store.Replay(ctx, p.name, types, p.tables.names, reset, p.apply)
	end(built(err))
	return err
}

// built is a rebuild's error for its span: none when another process
// built the tables meanwhile.
func built(err error) error {
	if errors.Is(err, errBuilt) {
		return nil
	}
	return err
}

// Background is a projection applied by Run after the command, in global
// order; its tables may lag.
type Background struct {
	app        *App
	name       string
	spanName   string
	projAttr   attribute.KeyValue
	metricAttr metric.MeasurementOption
	tables     *tables
	handlers   handlers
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

// NewBackground registers a background projection. It panics on a name
// as NewInline does.
func NewBackground(app *App, name string, opts ...ProjectionOption) *Background {
	app.addProjection(name)
	projAttr := attribute.String("urdr.projection", name)
	b := &Background{
		app:        app,
		name:       name,
		spanName:   "urdr.project " + name,
		projAttr:   projAttr,
		metricAttr: metric.WithAttributeSet(attribute.NewSet(projAttr)),
		tables:     newTables(app, name, projectionOpts(name, opts)),
		handlers:   handlers{},
		resume:     make(chan struct{}, 1),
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
	rep := &reporter{store: p.app.engine.Store, telemetry: p.app.telemetry, name: p.name, who: tracing.Projection(p.name)}
	for {
		var stopped store.Failure
		var recorded bool
		var resumed <-chan struct{}
		p.app.engine.Project(ctx, p.name, p.tables.versioned, p.advanceApply(), func(failing uint64, err error) {
			// Taken first, so that a resume after the failure is recorded
			// is not missed.
			resumed = p.app.engine.Resumed()
			// Recorded before Err reports it, so that Status shows it then.
			stopped, _, recorded = rep.report(ctx, failing, err, true)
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
	ctx, end := p.app.telemetry.startRoot(ctx, "urdr.stopped "+p.name, attribute.String("urdr.projection", p.name), positionAttr(stopped.Position))
	failures, err := p.app.engine.Store.Failures(ctx)
	end(err)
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

// advanceApply returns the store.Apply for a round of this projection:
// Queue alone when every handler queues its statements, so the adapter can
// pipeline the round without opening a database/sql transaction; Tx
// otherwise.
func (p *Background) advanceApply() store.Apply {
	if p.handlers.allQueued() {
		return store.Apply{Queue: p.queue}
	}
	return store.Apply{Tx: p.applyTx}
}

// queue applies the events of a projection whose handlers all queue their
// statements, returning them for the adapter to send with the round's
// position and COMMIT.
func (p *Background) queue(ctx context.Context, records []store.Record, version *store.ProjectionVersion) ([]store.Statement, error) {
	if err := p.tables.holds(version); err != nil {
		return nil, err
	}
	var w Writes
	for i, run := range p.handlers.runs(records) {
		failed := func(err error) error { return p.applyError(records, i, run, err) }
		w.fail = failed
		if err := p.project(ctx, run, func(ctx context.Context) error { return p.handlers.queue(ctx, &w, run) }); err != nil {
			return nil, failed(err)
		}
	}
	return w.stmts, nil
}

// applyTx applies the events of a projection that has at least one Tx
// handler, running each run's queued statements in order with its Tx
// handlers in tx.
func (p *Background) applyTx(ctx context.Context, tx *sql.Tx, records []store.Record, version *store.ProjectionVersion) error {
	if err := p.tables.holds(version); err != nil {
		return err
	}
	for i, run := range p.handlers.runs(records) {
		if err := p.project(ctx, run, func(ctx context.Context) error { return p.handlers.apply(ctx, tx, run) }); err != nil {
			return p.applyError(records, i, run, err)
		}
	}
	return nil
}

// applyError is the error of the run of the records from index i failing
// with err.
func (p *Background) applyError(records []store.Record, i int, run []store.Record, err error) error {
	r := run[0]
	ae := engine.ApplyError{Index: i, Position: r.Position, Err: fmt.Errorf("projection %s at position %d (%s version %d): %w", p.name, r.Position, r.Stream, r.Version, err)}
	if len(run) > 1 {
		// The records the run spans, those of stream types the
		// projection does not handle too.
		last := run[len(run)-1].Position
		ae.Run = slices.IndexFunc(records[i:], func(r store.Record) bool { return r.Position == last }) + 1
		ae.Err = fmt.Errorf("projection %s at a run of %d events from position %d (%s version %d): %w", p.name, len(run), r.Position, r.Stream, r.Version, err)
	}
	return ae
}

// Resume restarts the projection after it stopped on an event, in every
// process running it, e.g. once the code that failed is fixed or what it
// needed is in place. It is FailedPrecondition when the projection has not
// stopped. The requests (AdminService.ListRequests) list it as done by
// ctx's actor (WithActor).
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
	ctx, end := p.app.telemetry.start(ctx, "urdr.skip "+p.name, attribute.String("urdr.projection", p.name), positionAttr(position))
	err := p.app.engine.Store.SkipFailed(ctx, p.name, position, ActorFrom(ctx))
	end(err)
	if err != nil {
		return skipFailedErr(err, "projection "+p.name, position)
	}
	p.app.engine.Advanced()
	p.resumeHere()
	return nil
}

// Rebuild empties the projection's tables (WithSchema or WithReset) and
// makes it start over from the first event; queries see the tables fill
// up again, and Await waits for them. It also resumes a stopped
// projection, in every process running it. Use it after changing what the
// projection writes; WithVersion does it when the application next
// migrates. To keep serving the old tables while new ones are built,
// register the new code as another projection with tables of its own
// instead, and switch queries to it once it has caught up (Status).
func (p *Background) Rebuild(ctx context.Context) error {
	if p.tables.reset == nil {
		return errNoReset(p.name)
	}
	err := p.reset(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := p.tables.current(ctx, tx); err != nil {
			return err
		}
		return p.tables.reset(ctx, tx)
	})
	if err != nil {
		return rebuildFailure(err)
	}
	p.resumeHere()
	return nil
}

// build creates the projection's tables in the version this process runs
// and makes it start over from the first event, unless another process
// did meanwhile.
func (p *Background) build(ctx context.Context) error {
	if err := p.reset(ctx, p.tables.build); err != nil {
		return err
	}
	p.resumeHere()
	return nil
}

// reset runs reset and makes the projection start over from the first
// event, in a span.
func (p *Background) reset(ctx context.Context, reset func(context.Context, *sql.Tx) error) error {
	ctx, end := p.app.telemetry.start(ctx, "urdr.rebuild "+p.name, attribute.String("urdr.projection", p.name))
	err := p.app.engine.Store.Reset(ctx, p.name, p.tables.names, reset)
	end(built(err))
	return err
}

func (p *Background) projectionTables() *tables { return p.tables }

// Skipped returns the events the projection gave up on (SkipFailed).
func (p *Background) Skipped(ctx context.Context) ([]Skipped, error) {
	return skipped(ctx, p.app, p.name)
}

// Retry applies an event the projection gave up on, now, and forgets that
// it did when it succeeds. It is NotFound when the event was not skipped.
func (p *Background) Retry(ctx context.Context, position uint64) error {
	return retry(ctx, p.app, p.name, position, func(ctx context.Context, tx *sql.Tx, r store.Record) error {
		if err := p.tables.current(ctx, tx); errors.As(err, new(outdated)) {
			return engine.ApplyError{Position: r.Position, Err: err}
		} else if err != nil {
			return err
		}
		if len(p.handlers[r.Stream.Type]) == 0 {
			return nil
		}
		run := []store.Record{r}
		if err := p.project(ctx, run, func(ctx context.Context) error { return p.handlers.apply(ctx, tx, run) }); err != nil {
			return engine.ApplyError{Position: r.Position, Err: err}
		}
		return nil
	})
}

// consumerSpanOpts avoids allocating a []trace.SpanStartOption slice when
// a project span has no links.
var consumerSpanOpts = []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindConsumer)}

// project applies a run of events with apply, in the trace of the
// command that appended the first; a span of several events links to the
// commands of the others.
func (p *Background) project(ctx context.Context, run []store.Record, apply func(context.Context) error) (err error) {
	r := run[0]
	var links []trace.Link
	if len(run) > 1 {
		var seen map[string]bool
		for _, o := range run[1:] {
			if o.TraceContext == "" || o.TraceContext == r.TraceContext {
				continue
			}
			if seen == nil {
				seen = map[string]bool{r.TraceContext: true}
			}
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
	opts := consumerSpanOpts
	if len(links) > 0 || len(round) > 0 {
		opts = []trace.SpanStartOption{consumerSpanOpts[0], trace.WithLinks(append(links, round...)...)}
	}
	ctx, span := t.tracer.Start(ctx, p.spanName, opts...)
	if span.IsRecording() {
		if len(run) > 1 {
			span.SetAttributes(p.projAttr, streamAttr(r.Stream.String()), eventAttr(r),
				attribute.Int64("urdr.position", int64(r.Position)), attribute.Int("urdr.events", len(run)))
		} else {
			span.SetAttributes(p.projAttr, streamAttr(r.Stream.String()), eventAttr(r),
				attribute.Int64("urdr.position", int64(r.Position)))
		}
	}
	defer func() {
		if err != nil {
			fail(span, err)
		} else {
			t.applied.Add(ctx, int64(len(run)), p.metricAttr)
		}
		span.End()
	}()
	return apply(ctx)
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
	ctx, end := app.telemetry.start(ctx, "urdr.retry "+name, attribute.String("urdr.projection", name), positionAttr(position))
	err := app.engine.Store.Retry(ctx, name, position, apply)
	end(err)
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
