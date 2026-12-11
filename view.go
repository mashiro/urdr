package urdr

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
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

// ListOption configures View.List and StreamView.List queries.
type ListOption func(*listConfig)

type listConfig struct {
	index     string
	indexKind store.IndexKind
	desc      bool
	minOp     store.ViewRangeOp
	minVal    any
	maxOp     store.ViewRangeOp
	maxVal    any
	pageToken string
	pageSize  int32
	afterTok  string
}

// PageToken resumes listing from the previous page's Next token.
func PageToken(token string) ListOption {
	return func(c *listConfig) { c.pageToken = token }
}

// PageSize sets the maximum number of items to return (default 50, max 1000).
func PageSize(n int32) ListOption {
	return func(c *listConfig) { c.pageSize = n }
}

// Desc sorts the list in descending order.
func Desc() ListOption {
	return func(c *listConfig) { c.desc = true }
}

// AfterToken makes a background View's List wait until the view has passed
// the command consistency token before reading.
func AfterToken(token string) ListOption {
	return func(c *listConfig) { c.afterTok = token }
}

// Asc sorts the list by this secondary index in ascending order.
func (idx Index[V, T]) Asc() ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.desc = false
	}
}

// Desc sorts the list by this secondary index in descending order.
func (idx Index[V, T]) Desc() ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.desc = true
	}
}

// Eq filters rows where this index equals v.
func (idx Index[V, T]) Eq(v T) ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.minOp = store.OpEq
		c.minVal = v
	}
}

// Gt filters rows where this index is strictly greater than v.
func (idx Index[V, T]) Gt(v T) ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.minOp = store.OpGt
		c.minVal = v
	}
}

// Gte filters rows where this index is greater than or equal to v.
func (idx Index[V, T]) Gte(v T) ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.minOp = store.OpGte
		c.minVal = v
	}
}

// Lt filters rows where this index is strictly less than v.
func (idx Index[V, T]) Lt(v T) ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.maxOp = store.OpLt
		c.maxVal = v
	}
}

// Lte filters rows where this index is less than or equal to v.
func (idx Index[V, T]) Lte(v T) ListOption {
	return func(c *listConfig) {
		c.index = idx.name
		c.indexKind = idx.kind
		c.maxOp = store.OpLte
		c.maxVal = v
	}
}

// GetOption configures View.Get.
type GetOption func(*getConfig)

type getConfig struct {
	after string
}

// After makes a background View's Get wait until the view has passed the
// command consistency token before reading.
func After(token string) GetOption {
	return func(c *getConfig) { c.after = token }
}

// ViewOption configures a StreamView or View.
type ViewOption[V proto.Message] func(*viewOptions[V])

type viewOptions[V proto.Message] struct {
	background bool
	version    int64
	workers    int
	indexes    []ViewIndexDecl[V]
}

// Inline updates a View synchronously inside the command's PostgreSQL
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

type viewCursor struct {
	Key string `json:"k"`
	Str string `json:"s,omitempty"`
	Int int64  `json:"i,omitempty"`
	Bol bool   `json:"b,omitempty"`
	Tim int64  `json:"t,omitempty"`
}

func encodeViewCursor(row store.ViewRow, idx string, kind store.IndexKind) string {
	c := viewCursor{Key: row.Key}
	if idx != "" {
		v := row.Indexes[idx]
		switch kind {
		case store.IndexString:
			c.Str, _ = v.(string)
		case store.IndexInt64:
			c.Int, _ = v.(int64)
		case store.IndexBool:
			c.Bol, _ = v.(bool)
		case store.IndexTime:
			if t, ok := v.(time.Time); ok {
				c.Tim = t.UnixNano()
			}
		}
	}
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeViewCursor(tok string, idx string, kind store.IndexKind) (key string, val any, err error) {
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return "", nil, err
	}
	var c viewCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return "", nil, err
	}
	if idx == "" {
		return c.Key, nil, nil
	}
	switch kind {
	case store.IndexString:
		return c.Key, c.Str, nil
	case store.IndexInt64:
		return c.Key, c.Int, nil
	case store.IndexBool:
		return c.Key, c.Bol, nil
	case store.IndexTime:
		return c.Key, time.Unix(0, c.Tim).UTC(), nil
	}
	return c.Key, nil, nil
}

func listManagedView[V proto.Message](ctx context.Context, s store.Store, name string, version int64,
	await func(context.Context, string) error, idxSpecs map[string]store.IndexKind, opts ...ListOption) (Page[V], error) {
	cfg := listConfig{pageSize: 50}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.pageSize < 0 {
		return Page[V]{}, connect.Errorf(connect.CodeInvalidArgument, "page size %d is negative", cfg.pageSize)
	}
	if cfg.pageSize == 0 {
		cfg.pageSize = 50
	}
	if cfg.pageSize > 1000 {
		cfg.pageSize = 1000
	}
	if cfg.index != "" {
		if _, ok := idxSpecs[cfg.index]; !ok {
			return Page[V]{}, connect.Errorf(connect.CodeInvalidArgument, "view %s has no index %q", name, cfg.index)
		}
	}
	if cfg.afterTok != "" && await != nil {
		if err := await(ctx, cfg.afterTok); err != nil {
			return Page[V]{}, queryFailure(err)
		}
	}
	q := store.ViewQuery{
		View:      name,
		Version:   version,
		Index:     cfg.index,
		IndexKind: cfg.indexKind,
		Desc:      cfg.desc,
		MinOp:     cfg.minOp,
		MinVal:    cfg.minVal,
		MaxOp:     cfg.maxOp,
		MaxVal:    cfg.maxVal,
		Limit:     int(cfg.pageSize) + 1,
	}
	if cfg.pageToken != "" {
		k, v, err := decodeViewCursor(cfg.pageToken, cfg.index, cfg.indexKind)
		if err != nil {
			return Page[V]{}, connect.NewError(connect.CodeInvalidArgument, "invalid page token").WithCause(err)
		}
		q.HasAfter = true
		q.AfterKey = k
		q.AfterVal = v
	}
	rows, err := s.ListView(ctx, q)
	if err != nil {
		return Page[V]{}, queryFailure(err)
	}
	var next string
	if len(rows) > int(cfg.pageSize) {
		rows = rows[:cfg.pageSize]
		next = encodeViewCursor(rows[len(rows)-1], cfg.index, cfg.indexKind)
	}
	items := make([]V, len(rows))
	for i, row := range rows {
		msg := newProto[V]()
		if err := proto.Unmarshal(row.Data, msg); err != nil {
			return Page[V]{}, engine.Failure(fmt.Errorf("urdr: decoding view %s key %q: %w", name, row.Key, err))
		}
		items[i] = msg
	}
	return Page[V]{Items: items, Next: next}, nil
}

// --- StreamView: zero-read-before-write inline materialized view of a stream ---

// StreamView is an inline materialized view derived directly from a stream's
// post-command state S. It commits atomically in the command's PostgreSQL
// transaction in 1 round trip with zero read-before-write.
type StreamView[S State[S, E], E, V proto.Message] struct {
	app      *App
	stream   *Stream[S, E]
	name     string
	version  int64
	project  func(id string, state S) V
	indexes  []ViewIndexDecl[V]
	idxSpecs []store.ViewIndex
	idxMap   map[string]store.IndexKind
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
	descriptorOf[V]()
	if app.projections[name] {
		panic(fmt.Sprintf("urdr: projection or view %q is already registered", name))
	}
	o := viewOptions[V]{version: 1}
	for _, opt := range opts {
		opt(&o)
	}
	specs := make([]store.ViewIndex, len(o.indexes))
	idxMap := make(map[string]store.IndexKind, len(o.indexes))
	for i, idx := range o.indexes {
		sp := idx.spec()
		specs[i] = sp
		idxMap[sp.Name] = sp.Kind
	}
	sv := &StreamView[S, E, V]{
		app:      app,
		stream:   stream,
		name:     name,
		version:  o.version,
		project:  project,
		indexes:  o.indexes,
		idxSpecs: specs,
		idxMap:   idxMap,
	}
	app.projections[name] = true
	app.managedViews = append(app.managedViews, sv)
	stream.views = append(stream.views, sv.buildMutation)
	return sv
}

func (sv *StreamView[S, E, V]) viewName() string          { return sv.name }
func (sv *StreamView[S, E, V]) viewStreamTypes() []string { return []string{sv.stream.typ} }
func (sv *StreamView[S, E, V]) isBackground() bool        { return false }

func (sv *StreamView[S, E, V]) viewSpec() store.ViewSpec {
	return store.ViewSpec{Name: sv.name, Version: sv.version, Indexes: sv.idxSpecs}
}

func (sv *StreamView[S, E, V]) migrate(ctx context.Context, active int64, ok bool) error {
	if ok && active > sv.version {
		return fmt.Errorf("view %s: database is at version %d, application is at %d", sv.name, active, sv.version)
	}
	if ok && active < sv.version {
		if due, err := rebuildDue(ctx, sv.app, sv.name, sv.version); err != nil || !due {
			return err
		}
		if err := sv.rebuild(ctx); err != nil {
			return err
		}
		return sv.app.engine.Store.ActivateView(ctx, sv.name, sv.version)
	}
	return nil
}

// rebuildDue reports whether the view's active version is still older than
// version. The version a process read for all its views when it started
// can be old by the time it comes to this one: another process that
// started with it may have rebuilt the view since.
func rebuildDue(ctx context.Context, app *App, view string, version int64) (bool, error) {
	active, ok, err := app.engine.Store.ActiveViewVersion(ctx, view)
	if err != nil {
		return false, err
	}
	if ok && active > version {
		return false, fmt.Errorf("view %s: database is at version %d, application is at %d", view, active, version)
	}
	return !ok || active < version, nil
}

func (sv *StreamView[S, E, V]) buildMutation(id string, state S) (store.ViewMutation, error) {
	v := sv.project(id, state)
	m := store.ViewMutation{View: sv.name, Version: sv.version, Indexes: sv.idxSpecs}
	if !v.ProtoReflect().IsValid() {
		m.Deletes = []string{id}
		return m, nil
	}
	data, err := proto.Marshal(v)
	if err != nil {
		return store.ViewMutation{}, err
	}
	idxVals := make(map[string]any, len(sv.indexes))
	for _, idx := range sv.indexes {
		idxVals[idx.spec().Name] = idx.extract(v)
	}
	m.Upserts = []store.ViewRow{{Key: id, Data: data, Indexes: idxVals}}
	return m, nil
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
	var zero V
	data, ok, err := sv.app.engine.Store.GetView(ctx, sv.name, sv.version, id)
	if err != nil || !ok {
		return zero, false, err
	}
	msg := newProto[V]()
	if err := proto.Unmarshal(data, msg); err != nil {
		return zero, false, fmt.Errorf("urdr: decoding view %s key %q: %w", sv.name, id, err)
	}
	return msg, true, nil
}

// GetMany reads materialized rows in one batch, keyed by ID. Missing IDs are
// omitted and duplicate IDs return one entry. Messages belong to the caller.
func (sv *StreamView[S, E, V]) GetMany(ctx context.Context, ids []string) (map[string]V, error) {
	return getManyViews[V](ctx, sv.app.engine.Store, sv.name, sv.version, ids)
}

func getManyViews[V proto.Message](ctx context.Context, s store.Views, name string, version int64, keys []string) (map[string]V, error) {
	out := make(map[string]V)
	if len(keys) == 0 {
		return out, nil
	}
	unique := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; !ok {
			unique = append(unique, key)
			seen[key] = struct{}{}
		}
	}
	rows, err := s.GetViews(ctx, name, version, unique)
	if err != nil {
		return nil, err
	}
	for key, data := range rows {
		msg := newProto[V]()
		if err := proto.Unmarshal(data, msg); err != nil {
			return nil, fmt.Errorf("urdr: decoding view %s key %q: %w", name, key, err)
		}
		out[key] = msg
	}
	return out, nil
}

// List queries the view with keyset pagination and optional typed secondary
// index filters/ordering.
func (sv *StreamView[S, E, V]) List(ctx context.Context, opts ...ListOption) (Page[V], error) {
	return listManagedView[V](ctx, sv.app.engine.Store, sv.name, sv.version, nil, sv.idxMap, opts...)
}

// Rebuild empties and replays the StreamView from all existing events.
func (sv *StreamView[S, E, V]) Rebuild(ctx context.Context) error {
	return sv.rebuild(ctx)
}

// --- View: event-driven typed materialized view (Inline OR Background) ---

// ViewTx collects typed mutations for a batch of events in a View handler.
// Read-modify-write calls (Update / UpdateIfExists) are automatically
// prefetched in one query, folded in memory in event order, and flushed in
// one batched upsert/delete.
type ViewTx[V proto.Message] struct {
	ops []viewOp[V]
}

type viewOpKind int

const (
	viewPut viewOpKind = iota
	viewUpdate
	viewUpdateIfExists
	viewDelete
)

type viewOp[V proto.Message] struct {
	kind   viewOpKind
	key    string
	val    V
	update func(V) V
}

// Put writes val at key (or deletes key if val is nil/invalid).
func (w *ViewTx[V]) Put(key string, val V) {
	if !val.ProtoReflect().IsValid() {
		w.Delete(key)
		return
	}
	w.ops = append(w.ops, viewOp[V]{kind: viewPut, key: key, val: val})
}

// Update modifies the row at key (passing a fresh zero message if key does
// not exist yet). Returning nil deletes the row.
func (w *ViewTx[V]) Update(key string, fn func(cur V) V) {
	w.ops = append(w.ops, viewOp[V]{kind: viewUpdate, key: key, update: fn})
}

// UpdateIfExists modifies the row at key only if it already exists. Returning
// nil deletes the row.
func (w *ViewTx[V]) UpdateIfExists(key string, fn func(cur V) V) {
	w.ops = append(w.ops, viewOp[V]{kind: viewUpdateIfExists, key: key, update: fn})
}

// Delete deletes the row at key.
func (w *ViewTx[V]) Delete(key string) {
	w.ops = append(w.ops, viewOp[V]{kind: viewDelete, key: key})
}

// View is a typed protobuf materialized view updated from one or more stream
// types, either inline in the command transaction or asynchronously per shard
// in the background.
type View[V proto.Message] struct {
	app        *App
	name       string
	background bool
	version    int64
	workers    int
	indexes    []ViewIndexDecl[V]
	idxSpecs   []store.ViewIndex
	idxMap     map[string]store.IndexKind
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
	descriptorOf[V]()
	if app.projections[name] {
		panic(fmt.Sprintf("urdr: projection or view %q is already registered", name))
	}
	o := viewOptions[V]{version: 1}
	for _, opt := range opts {
		opt(&o)
	}
	if o.workers == 0 {
		o.workers = app.defaultWorkers()
	}
	specs := make([]store.ViewIndex, len(o.indexes))
	idxMap := make(map[string]store.IndexKind, len(o.indexes))
	for i, idx := range o.indexes {
		sp := idx.spec()
		specs[i] = sp
		idxMap[sp.Name] = sp.Kind
	}
	followerKey := name
	if o.version > 1 {
		followerKey = fmt.Sprintf("%s@v%d", name, o.version)
	}
	v := &View[V]{
		app:         app,
		name:        name,
		background:  o.background,
		version:     o.version,
		workers:     o.workers,
		indexes:     o.indexes,
		idxSpecs:    specs,
		idxMap:      idxMap,
		handlers:    map[string][]func(context.Context, *ViewTx[V], store.Record) error{},
		followerKey: followerKey,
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

func (v *View[V]) viewName() string     { return v.name }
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

func (v *View[V]) viewSpec() store.ViewSpec {
	return store.ViewSpec{Name: v.name, Version: v.version, Indexes: v.idxSpecs}
}

func (v *View[V]) migrate(ctx context.Context, active int64, ok bool) error {
	if ok && active > v.version {
		return fmt.Errorf("view %s: database is at version %d, application is at %d", v.name, active, v.version)
	}
	if ok && active < v.version {
		if v.background {
			// Blue-green mode: backfill v<version> in background while v<active> keeps serving!
			v.blueGreen.Store(true)
			v.followerKey = fmt.Sprintf("%s@v%d", v.name, v.version)
			return nil
		}
		// Inline view: replay synchronously and activate.
		if due, err := rebuildDue(ctx, v.app, v.name, v.version); err != nil || !due {
			return err
		}
		if err := v.rebuild(ctx); err != nil {
			return err
		}
		return v.app.engine.Store.ActivateView(ctx, v.name, v.version)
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
	// Collect keys that need prefetching (first op on a key is Update or UpdateIfExists).
	needSet := map[string]struct{}{}
	written := map[string]bool{}
	for _, op := range w.ops {
		switch op.kind {
		case viewPut, viewDelete:
			written[op.key] = true
		case viewUpdate, viewUpdateIfExists:
			if !written[op.key] {
				needSet[op.key] = struct{}{}
			}
		}
	}
	prefetched := map[string][]byte{}
	if len(needSet) > 0 {
		keys := make([]string, 0, len(needSet))
		for k := range needSet {
			keys = append(keys, k)
		}
		var err error
		prefetched, err = v.app.engine.Store.GetViewsTx(ctx, tx, v.name, v.version, keys)
		if err != nil {
			return err
		}
	}

	// Fold all operations in memory in exact event order, coalescing repeated
	// updates to the same key into 1 final upsert or delete!
	type entry struct {
		exists bool
		val    V
	}
	state := make(map[string]entry, len(w.ops))
	var order []string
	load := func(key string) (entry, error) {
		if e, ok := state[key]; ok {
			return e, nil
		}
		order = append(order, key)
		raw, ok := prefetched[key]
		if !ok {
			return entry{}, nil
		}
		msg := newProto[V]()
		if err := proto.Unmarshal(raw, msg); err != nil {
			return entry{}, err
		}
		return entry{exists: true, val: msg}, nil
	}

	for _, op := range w.ops {
		switch op.kind {
		case viewPut:
			if _, seen := state[op.key]; !seen {
				order = append(order, op.key)
			}
			state[op.key] = entry{exists: true, val: op.val}
		case viewDelete:
			if _, seen := state[op.key]; !seen {
				order = append(order, op.key)
			}
			state[op.key] = entry{exists: false}
		case viewUpdate:
			cur, err := load(op.key)
			if err != nil {
				return err
			}
			arg := cur.val
			if !cur.exists {
				arg = newProto[V]()
			}
			next := op.update(arg)
			if !next.ProtoReflect().IsValid() {
				state[op.key] = entry{exists: false}
			} else {
				state[op.key] = entry{exists: true, val: next}
			}
		case viewUpdateIfExists:
			cur, err := load(op.key)
			if err != nil {
				return err
			}
			if !cur.exists {
				continue
			}
			next := op.update(cur.val)
			if !next.ProtoReflect().IsValid() {
				state[op.key] = entry{exists: false}
			} else {
				state[op.key] = entry{exists: true, val: next}
			}
		}
	}

	m := store.ViewMutation{View: v.name, Version: v.version, Indexes: v.idxSpecs}
	for _, k := range order {
		e := state[k]
		if !e.exists {
			m.Deletes = append(m.Deletes, k)
			continue
		}
		data, err := proto.Marshal(e.val)
		if err != nil {
			return err
		}
		idxVals := make(map[string]any, len(v.indexes))
		for _, idx := range v.indexes {
			idxVals[idx.spec().Name] = idx.extract(e.val)
		}
		m.Upserts = append(m.Upserts, store.ViewRow{Key: k, Data: data, Indexes: idxVals})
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
	var zero V
	var cfg getConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.after != "" {
		if err := v.Await(ctx, cfg.after); err != nil {
			return zero, false, queryFailure(err)
		}
	}
	data, ok, err := v.app.engine.Store.GetView(ctx, v.name, 0, key)
	if err != nil || !ok {
		return zero, false, err
	}
	msg := newProto[V]()
	if err := proto.Unmarshal(data, msg); err != nil {
		return zero, false, fmt.Errorf("urdr: decoding view %s key %q: %w", v.name, key, err)
	}
	return msg, true, nil
}

// GetMany reads rows in one batch after the optional consistency barrier.
// Missing keys are omitted, duplicates collapse, and the active view version
// is resolved once for the entire batch. After is validated even for no keys.
func (v *View[V]) GetMany(ctx context.Context, keys []string, opts ...GetOption) (map[string]V, error) {
	var cfg getConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.after != "" {
		if err := v.Await(ctx, cfg.after); err != nil {
			return nil, queryFailure(err)
		}
	}
	return getManyViews[V](ctx, v.app.engine.Store, v.name, 0, keys)
}

// List queries the view with keyset pagination and optional typed secondary
// index filters/ordering.
func (v *View[V]) List(ctx context.Context, opts ...ListOption) (Page[V], error) {
	return listManagedView[V](ctx, v.app.engine.Store, v.name, 0, v.Await, v.idxMap, opts...)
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
