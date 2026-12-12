package urdr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// ViewIndexDecl is a typed secondary index declared on a StreamView or View
// holding protobuf message V.
type ViewIndexDecl[V proto.Message] interface {
	spec() store.ViewIndex
	extract(v V) any
}

// Index declares a typed secondary index column on a StreamView or View.
// Its query methods (Asc, Desc, Eq, Gt, Gte, Lt, Lte) check value types at
// compile time.
type Index[V proto.Message, T any] struct {
	name string
	kind store.IndexKind
	get  func(V) T
}

func (idx Index[V, T]) spec() store.ViewIndex {
	return store.ViewIndex{Name: idx.name, Kind: idx.kind}
}

func (idx Index[V, T]) extract(v V) any {
	return idx.get(v)
}

// StringIndex declares a string secondary index on a view.
func StringIndex[V proto.Message](name string, get func(V) string) Index[V, string] {
	return Index[V, string]{name: name, kind: store.IndexString, get: get}
}

// IntIndex declares an int64 secondary index on a view.
func IntIndex[V proto.Message](name string, get func(V) int64) Index[V, int64] {
	return Index[V, int64]{name: name, kind: store.IndexInt64, get: get}
}

// BoolIndex declares a bool secondary index on a view.
func BoolIndex[V proto.Message](name string, get func(V) bool) Index[V, bool] {
	return Index[V, bool]{name: name, kind: store.IndexBool, get: get}
}

// TimeIndex declares a timestamp secondary index on a view.
func TimeIndex[V proto.Message](name string, get func(V) time.Time) Index[V, time.Time] {
	return Index[V, time.Time]{name: name, kind: store.IndexTime, get: get}
}

// ViewOption configures a StreamView or View.
type ViewOption[V proto.Message] func(*viewOptions[V])

type viewOptions[V proto.Message] struct {
	viewDefinition[V]
	background bool
	workers    int
}

// viewDefinition describes the table shared by the read and write paths.
type viewDefinition[V proto.Message] struct {
	app        *App
	name       string
	version    int64
	indexes    []ViewIndexDecl[V]
	idxSpecs   []store.ViewIndex
	indexNames map[string]bool
}

func configureView[V proto.Message](app *App, name string, opts []ViewOption[V]) viewOptions[V] {
	descriptorOf[V]()
	if app.projections[name] {
		panic(fmt.Sprintf("urdr: projection or view %q is already registered", name))
	}
	o := viewOptions[V]{viewDefinition: viewDefinition[V]{app: app, name: name, version: 1}}
	for _, opt := range opts {
		opt(&o)
	}
	o.idxSpecs = make([]store.ViewIndex, len(o.indexes))
	o.indexNames = make(map[string]bool, len(o.indexes))
	for i, idx := range o.indexes {
		spec := idx.spec()
		o.idxSpecs[i] = spec
		o.indexNames[spec.Name] = true
	}
	return o
}

func (d *viewDefinition[V]) viewName() string { return d.name }

func (d *viewDefinition[V]) viewSpec() store.ViewSpec {
	return store.ViewSpec{Name: d.name, Version: d.version, Indexes: d.idxSpecs}
}

// InlineMode updates a View synchronously inside the command's PostgreSQL
// transaction.
func InlineMode[V proto.Message]() ViewOption[V] {
	return func(o *viewOptions[V]) { o.background = false }
}

// BackgroundMode updates a View asynchronously per shard across app processes.
func BackgroundMode[V proto.Message]() ViewOption[V] {
	return func(o *viewOptions[V]) { o.background = true }
}

// WithViewVersion sets the view's schema version (default 1). Raising it on
// a background View triggers a zero-downtime blue-green rebuild while the
// previous version keeps serving queries.
func WithViewVersion[V proto.Message](v int) ViewOption[V] {
	if v < 1 {
		panic(fmt.Sprintf("urdr: WithViewVersion(%d) must be >= 1", v))
	}
	return func(o *viewOptions[V]) { o.version = int64(v) }
}

// WithIndexes declares typed secondary indexes on the view's backing table.
func WithIndexes[V proto.Message](idxs ...ViewIndexDecl[V]) ViewOption[V] {
	return func(o *viewOptions[V]) { o.indexes = append(o.indexes, idxs...) }
}

// WithViewWorkers sets the number of shard worker groups for a background
// View (default min(shards, 8)).
func WithViewWorkers[V proto.Message](n int) ViewOption[V] {
	if n < 1 {
		panic(fmt.Sprintf("urdr: WithViewWorkers(%d) must be >= 1", n))
	}
	return func(o *viewOptions[V]) { o.workers = n }
}

func newProto[V proto.Message]() V {
	var zero V
	return zero.ProtoReflect().Type().New().Interface().(V)
}

// StreamView is an inline materialized view derived directly from a stream's
// post-command state S. It commits atomically in the command's PostgreSQL
// transaction without reading the view first.
type StreamView[S State[S, E], E, V proto.Message] struct {
	viewDefinition[V]
	stream  *Stream[S, E]
	project func(id string, state S) V
}

// NewStreamView registers an inline materialized view derived from stream's
// state S. Returning a nil/invalid V from project deletes the row from the
// view.
func NewStreamView[S State[S, E], E, V proto.Message](
	app *App,
	stream *Stream[S, E],
	name string,
	project func(id string, state S) V,
	opts ...ViewOption[V],
) *StreamView[S, E, V] {
	app.register("registering stream view " + name)
	o := configureView(app, name, opts)
	sv := &StreamView[S, E, V]{viewDefinition: o.viewDefinition, stream: stream, project: project}
	app.projections[name] = true
	app.managedViews = append(app.managedViews, sv)
	stream.views = append(stream.views, sv.buildMutation)
	return sv
}

func (sv *StreamView[S, E, V]) viewStreamTypes() []string { return []string{sv.stream.typ} }
func (sv *StreamView[S, E, V]) isBackground() bool        { return false }

func (sv *StreamView[S, E, V]) migrate(ctx context.Context, active int64, ok bool) error {
	return sv.migrateInline(ctx, active, ok, sv.rebuild)
}

func (d *viewDefinition[V]) migrateInline(ctx context.Context, active int64, ok bool, rebuild func(context.Context) error) error {
	if !ok || active == d.version {
		return nil
	}
	if active > d.version {
		return d.newerVersionError(active)
	}
	// Another process may have rebuilt the table since migration started.
	active, ok, err := d.app.engine.Store.ActiveViewVersion(ctx, d.name)
	if err != nil {
		return err
	}
	if ok && active > d.version {
		return d.newerVersionError(active)
	}
	if ok && active == d.version {
		return nil
	}
	if err := rebuild(ctx); err != nil {
		return err
	}
	return d.app.engine.Store.ActivateView(ctx, d.name, d.version)
}

func (d *viewDefinition[V]) newerVersionError(active int64) error {
	return fmt.Errorf("view %s: database is at version %d, application is at %d", d.name, active, d.version)
}

func (sv *StreamView[S, E, V]) buildMutation(id string, state S) (store.ViewMutation, error) {
	m := store.ViewMutation{View: sv.name, Version: sv.version, Indexes: sv.idxSpecs}
	if err := appendViewRow(&m, id, sv.project(id, state), sv.indexes); err != nil {
		return store.ViewMutation{}, err
	}
	return m, nil
}

func appendViewRow[V proto.Message](m *store.ViewMutation, key string, val V, indexes []ViewIndexDecl[V]) error {
	if !val.ProtoReflect().IsValid() {
		m.Deletes = append(m.Deletes, key)
		return nil
	}
	data, err := proto.Marshal(val)
	if err != nil {
		return err
	}
	row := store.ViewRow{Key: key, Data: data, Indexes: make(map[string]any, len(indexes))}
	for _, idx := range indexes {
		row.Indexes[idx.spec().Name] = idx.extract(val)
	}
	m.Upserts = append(m.Upserts, row)
	return nil
}

func (sv *StreamView[S, E, V]) rebuild(ctx context.Context) error {
	// A stream's state and the version it is at.
	type folded struct {
		state   S
		version uint64
	}
	// The streams of the events applied last. A stream's events are replayed
	// in order, so one whose events go on is folded on from here.
	var before map[string]folded
	return sv.app.engine.Store.Replay(ctx, sv.name, []string{sv.stream.typ}, nil,
		func(ctx context.Context, tx store.Tx) error {
			before = nil
			return sv.app.engine.Store.ResetView(ctx, tx, sv.name, sv.version)
		},
		func(ctx context.Context, tx store.Tx, records []store.Record) error {
			streams := make(map[string]folded)
			var ids []string
			for _, r := range records {
				id := r.Stream.ID
				at, ok := streams[id]
				if !ok {
					ids = append(ids, id)
					at = before[id]
				}
				if r.Version > at.version+1 {
					// The events before this one are not at hand.
					state, version, err := sv.stream.fold(ctx, id, 0)
					if err != nil {
						return err
					}
					at = folded{state, version}
				}
				if r.Version == at.version+1 {
					e, err := sv.stream.decode(r)
					if err != nil {
						return err
					}
					at = folded{at.state.Apply(e), r.Version}
				}
				streams[id] = at
			}
			before = streams
			muts := make([]store.ViewMutation, 0, len(ids))
			for _, id := range ids {
				m, err := sv.buildMutation(id, streams[id].state)
				if err != nil {
					return err
				}
				muts = append(muts, m)
			}
			return sv.app.engine.Store.ApplyViewsTx(ctx, tx, muts)
		},
	)
}

// Get reads the materialized view row for id.
func (sv *StreamView[S, E, V]) Get(ctx context.Context, id string) (V, bool, error) {
	return sv.get(ctx, sv.version, id)
}

// GetMany reads materialized rows in one batch, keyed by ID. Missing IDs are
// omitted and duplicate IDs return one entry. Messages belong to the caller.
func (sv *StreamView[S, E, V]) GetMany(ctx context.Context, ids []string) (map[string]V, error) {
	return sv.getMany(ctx, sv.version, ids)
}

// List queries the view with keyset pagination and optional typed secondary
// index filters/ordering.
func (sv *StreamView[S, E, V]) List(ctx context.Context, opts ...ListOption) (Page[V], error) {
	return sv.list(ctx, sv.version, nil, opts...)
}

// Rebuild empties and replays the StreamView from all existing events.
func (sv *StreamView[S, E, V]) Rebuild(ctx context.Context) error {
	return sv.rebuild(ctx)
}

// View is a typed protobuf materialized view updated from one or more stream
// types, either inline in the command transaction or asynchronously per shard
// in the background.
type View[V proto.Message] struct {
	viewDefinition[V]
	background bool
	workers    int
	handlers   map[string][]func(context.Context, *ViewTx[V], store.Record) error

	// Background runtime state (follower name may be "<name>@v<N>" during
	// blue-green backfill before active_version flips).
	mu          sync.Mutex
	stoppedErr  error
	blueGreen   atomic.Bool
	followerKey string
}

// NewView registers an event-driven typed View. Pass BackgroundMode[V]() for
// asynchronous sharded updates (with blue-green versioned rebuilds) or
// InlineMode[V]() (the default) for synchronous command-transaction updates.
func NewView[V proto.Message](app *App, name string, opts ...ViewOption[V]) *View[V] {
	app.register("registering view " + name)
	o := configureView(app, name, opts)
	if o.workers == 0 {
		o.workers = app.defaultWorkers()
	}
	followerKey := name
	if o.version > 1 {
		followerKey = fmt.Sprintf("%s@v%d", name, o.version)
	}
	v := &View[V]{
		viewDefinition: o.viewDefinition,
		background:     o.background,
		workers:        o.workers,
		handlers:       map[string][]func(context.Context, *ViewTx[V], store.Record) error{},
		followerKey:    followerKey,
	}
	app.projections[name] = true
	app.managedViews = append(app.managedViews, v)
	if v.background {
		app.bgViews = append(app.bgViews, v)
	} else {
		app.inlineViews = append(app.inlineViews, v)
	}
	return v
}

// Project registers a typed event handler updating view from stream's events.
func Project[S State[S, E], E, V proto.Message](
	v *View[V],
	stream *Stream[S, E],
	fn func(ctx context.Context, w *ViewTx[V], e Envelope[E]) error,
) {
	v.app.register("registering handler on view " + v.name)
	v.handlers[stream.typ] = append(v.handlers[stream.typ], func(ctx context.Context, w *ViewTx[V], r store.Record) error {
		ev, err := stream.decode(r)
		if err != nil {
			return err
		}
		return fn(ctx, w, envelopeIn(ctx, r, ev))
	})
}

// ProjectEvent registers a handler for a single event case of stream on view.
func ProjectEvent[S State[S, E], E, EV, V proto.Message](
	v *View[V],
	stream *Stream[S, E],
	get func(E) EV,
	fn func(ctx context.Context, w *ViewTx[V], e Envelope[E], event EV) error,
) {
	Project(v, stream, func(ctx context.Context, w *ViewTx[V], e Envelope[E]) error {
		if ev := get(e.Event); ev.ProtoReflect().IsValid() {
			return fn(ctx, w, e, ev)
		}
		return nil
	})
}

func (v *View[V]) follower() {}

func (v *View[V]) followerName() string { return v.followerKey }
func (v *View[V]) isBackground() bool   { return v.background }
func (v *View[V]) viewStreamTypes() []string {
	types := make([]string, 0, len(v.handlers))
	for t := range v.handlers {
		types = append(types, t)
	}
	slices.Sort(types)
	return types
}

func (v *View[V]) migrate(ctx context.Context, active int64, ok bool) error {
	if !v.background {
		return v.migrateInline(ctx, active, ok, v.rebuild)
	}
	if ok && active > v.version {
		return v.newerVersionError(active)
	}
	if ok && active < v.version {
		// Keep serving the active table until the new version catches up.
		v.blueGreen.Store(true)
		v.followerKey = fmt.Sprintf("%s@v%d", v.name, v.version)
	}
	return nil
}

func (v *View[V]) handles(streamType string) bool { return len(v.handlers[streamType]) > 0 }

func (v *View[V]) applyRecords(ctx context.Context, tx store.Tx, records []store.Record) error {
	var w ViewTx[V]
	for i, r := range records {
		hs := v.handlers[r.Stream.Type]
		for _, h := range hs {
			if err := h(ctx, &w, r); err != nil {
				return engine.ApplyError{Index: i, Run: 1, Key: r.Key(), Err: err}
			}
		}
	}
	if len(w.ops) == 0 {
		return nil
	}

	var rows map[string][]byte
	if keys := w.prefetchKeys(); len(keys) > 0 {
		var err error
		rows, err = v.app.engine.Store.GetViewsTx(ctx, tx, v.name, v.version, keys)
		if err != nil {
			return err
		}
	}

	m := store.ViewMutation{View: v.name, Version: v.version, Indexes: v.idxSpecs}
	if err := w.fold(rows, &m, v.indexes); err != nil {
		return err
	}
	if len(m.Upserts) == 0 && len(m.Deletes) == 0 {
		return nil
	}
	return v.app.engine.Store.ApplyViewsTx(ctx, tx, []store.ViewMutation{m})
}

func (v *View[V]) run(ctx context.Context) {
	name := v.followerKey
	onCaughtUp := func(ctx context.Context) {
		if !v.blueGreen.Load() {
			return
		}
		prog, err := v.app.engine.Store.Progress(ctx, name)
		if err != nil || prog.Behind > 0 {
			return
		}
		if err := v.app.engine.Store.ActivateView(ctx, v.name, v.version); err != nil {
			slog.WarnContext(ctx, "urdr: activating rebuilt view failed", "view", v.name, "version", v.version, "err", err)
			return
		}
		v.blueGreen.Store(false)
		slog.InfoContext(ctx, "urdr: activated blue-green view version", "view", v.name, "version", v.version)
	}
	v.app.engine.Project(ctx, name, v.workers, false,
		func(ctx context.Context, tx store.Tx, records []store.Record, _ *store.ProjectionVersion) error {
			return v.applyRecords(ctx, tx, records)
		},
		func(key store.EventKey, err error) {
			v.mu.Lock()
			v.stoppedErr = err
			v.mu.Unlock()
			_, _, _ = v.app.engine.Store.ReportFailure(ctx, "", store.Failure{
				Name:    name,
				Key:     key,
				Error:   err.Error(),
				Stopped: true,
			})
		},
		func(key store.EventKey, err error) {
			if err != nil {
				_, _, _ = v.app.engine.Store.ReportFailure(ctx, "", store.Failure{
					Name:  name,
					Key:   key,
					Error: err.Error(),
				})
			}
		},
		onCaughtUp,
	)
}

func (v *View[V]) stopped() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.stoppedErr
}

// Await waits until a background View has processed every shard/seq named in
// token. For an inline View, Await returns nil immediately.
func (v *View[V]) Await(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	if !v.background {
		_, err := v.app.engine.LocalToken(ctx, token)
		return err
	}
	return v.app.engine.Await(ctx, v.followerKey, token, v.stopped)
}

// Get reads the row for key from the view (awaiting After(token) first when
// provided on a background view).
func (v *View[V]) Get(ctx context.Context, key string, opts ...GetOption) (V, bool, error) {
	if err := v.awaitRead(ctx, opts); err != nil {
		var zero V
		return zero, false, err
	}
	return v.get(ctx, 0, key)
}

// GetMany reads rows in one batch after the optional consistency barrier.
// Missing keys are omitted, duplicates collapse, and the active view version
// is resolved once for the entire batch. After is validated even for no keys.
func (v *View[V]) GetMany(ctx context.Context, keys []string, opts ...GetOption) (map[string]V, error) {
	if err := v.awaitRead(ctx, opts); err != nil {
		return nil, err
	}
	return v.getMany(ctx, 0, keys)
}

func (v *View[V]) awaitRead(ctx context.Context, opts []GetOption) error {
	var cfg getConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := v.Await(ctx, cfg.after); err != nil {
		return queryFailure(err)
	}
	return nil
}

// List queries the view with keyset pagination and optional typed secondary
// index filters/ordering.
func (v *View[V]) List(ctx context.Context, opts ...ListOption) (Page[V], error) {
	return v.list(ctx, 0, v.Await, opts...)
}

// Rebuild empties and rebuilds the view from scratch.
func (v *View[V]) Rebuild(ctx context.Context) error {
	return v.rebuild(ctx)
}

func (v *View[V]) rebuild(ctx context.Context) error {
	if v.background {
		return v.app.engine.Store.Reset(ctx, v.followerKey, nil, func(ctx context.Context, tx store.Tx) error {
			return v.app.engine.Store.ResetView(ctx, tx, v.name, v.version)
		})
	}
	return v.app.engine.Store.Replay(ctx, v.name, v.viewStreamTypes(), nil,
		func(ctx context.Context, tx store.Tx) error {
			return v.app.engine.Store.ResetView(ctx, tx, v.name, v.version)
		},
		func(ctx context.Context, tx store.Tx, records []store.Record) error {
			return v.applyRecords(ctx, tx, records)
		},
	)
}

func (v *View[V]) retry(ctx context.Context, key store.EventKey) error {
	return v.app.engine.Store.Retry(ctx, v.followerKey, key, func(ctx context.Context, tx store.Tx, rec store.Record) error {
		return v.applyRecords(ctx, tx, []store.Record{rec})
	})
}

func (v *View[V]) resume(ctx context.Context, actor string) error {
	v.mu.Lock()
	v.stoppedErr = nil
	v.mu.Unlock()
	return v.app.engine.Store.Resume(ctx, v.followerKey, actor)
}

func (v *View[V]) skipFailed(ctx context.Context, key store.EventKey, actor string) error {
	v.mu.Lock()
	v.stoppedErr = nil
	v.mu.Unlock()
	return v.app.engine.Store.SkipFailed(ctx, v.followerKey, key, actor)
}

// managedView is the untyped interface App uses to migrate, rebuild, and
// inspect StreamViews and Views.
type managedView interface {
	viewName() string
	viewStreamTypes() []string
	isBackground() bool
	viewSpec() store.ViewSpec
	// migrate brings the view to its version, from the version that is
	// active, if one is.
	migrate(ctx context.Context, active int64, ok bool) error
	rebuild(ctx context.Context) error
}

type inlineViewRunner interface {
	applyRecords(ctx context.Context, tx store.Tx, records []store.Record) error
	// handles reports whether the view projects events of the stream type.
	handles(streamType string) bool
}

type bgViewRunner interface {
	Follower
	managedView
	followerName() string
	run(ctx context.Context)
	stopped() error
	retry(ctx context.Context, key store.EventKey) error
	resume(ctx context.Context, actor string) error
	skipFailed(ctx context.Context, key store.EventKey, actor string) error
}

// Awaiter is implemented by background Views (*View[V]), background SQL
// projections (*Background) and reactors (*Reactor) for queries that read
// what a command's events led to.
type Awaiter interface {
	Await(ctx context.Context, token string) error
}

// Suppress unused import warning when errors is used in future methods.
var _ = errors.Is
