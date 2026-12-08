package urdr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// State is a stream's state; its zero value is the state of an empty stream.
// E is the stream type's event union: a proto message with one oneof.
type State[S any, E proto.Message] interface {
	Apply(event E) S
}

// Events is a convenience for returning a slice of events.
func Events[E proto.Message](events ...E) []E {
	return events
}

// Stream is a stream type: its streams are named "<type>-<id>", their state
// is S and their events are E.
type Stream[S State[S, E], E proto.Message] struct {
	app    *App
	typ    string
	oneof  protoreflect.OneofDescriptor
	upcast func(E) E
	// snapshotEvery is 0 without snapshots.
	snapshotEvery   uint64
	snapshotVersion string
	marshal         func(S) ([]byte, error)
	unmarshal       func([]byte) (S, error)
}

// NewStream registers a stream type. It panics when the type is already
// registered or E is not a message whose fields are all in one oneof.
func NewStream[S State[S, E], E proto.Message](app *App, typ string) *Stream[S, E] {
	app.register("registering stream type " + typ)
	if t := reflect.TypeFor[S](); t.Kind() == reflect.Pointer || t.Kind() == reflect.Interface {
		panic(fmt.Sprintf("urdr: stream type %q has the state %v, whose zero value is nil; use a struct type", typ, t))
	}
	if _, ok := app.streams[typ]; ok {
		panic(fmt.Sprintf("urdr: stream type %q is already registered", typ))
	}
	oneof := unionOf(descriptorOf[E]())
	app.streams[typ] = oneof
	return &Stream[S, E]{app: app, typ: typ, oneof: oneof}
}

// descriptorOf returns the descriptor of the message type M. It panics if
// M is an interface, such as proto.Message, rather than a message type.
func descriptorOf[M proto.Message]() protoreflect.MessageDescriptor {
	var zero M
	if any(zero) == nil {
		panic(fmt.Sprintf("urdr: %v is not a message type", reflect.TypeFor[M]()))
	}
	return zero.ProtoReflect().Descriptor()
}

// unionOf returns the oneof of an event union, a message whose fields are
// all in one oneof. It panics if desc is not one.
func unionOf(desc protoreflect.MessageDescriptor) protoreflect.OneofDescriptor {
	oneofs := desc.Oneofs()
	if oneofs.Len() != 1 || oneofs.Get(0).IsSynthetic() || oneofs.Get(0).Fields().Len() != desc.Fields().Len() {
		panic(fmt.Sprintf("urdr: %s must hold its events in one oneof and nothing else", desc.FullName()))
	}
	return oneofs.Get(0)
}

// Upcast makes every event of the stream type pass through fn when it is
// read: by the state, projections, reactors and subscriptions. It rewrites
// events stored in an older shape into the current one; what is stored
// stays as written.
func (s *Stream[S, E]) Upcast(fn func(E) E) {
	s.app.register("Upcast of " + s.typ)
	s.upcast = fn
}

// SnapshotEvery makes the stream type store its state every n versions, so
// loading a stream reads only the events after its latest snapshot. The
// state is stored as JSON (its exported fields) unless SnapshotWith sets
// another encoding. stateVersion names the state's shape: change it when
// the state type, its encoding or an upcaster changes, and snapshots of
// other versions are ignored.
func (s *Stream[S, E]) SnapshotEvery(n uint64, stateVersion string) {
	s.app.register("SnapshotEvery of " + s.typ)
	s.snapshotEvery = n
	s.snapshotVersion = stateVersion
}

// SnapshotWith sets how snapshots encode the state.
func (s *Stream[S, E]) SnapshotWith(marshal func(S) ([]byte, error), unmarshal func([]byte) (S, error)) {
	s.app.register("SnapshotWith of " + s.typ)
	s.marshal = marshal
	s.unmarshal = unmarshal
}

func (s *Stream[S, E]) encodeState(state S) ([]byte, error) {
	if s.marshal != nil {
		return s.marshal(state)
	}
	return json.Marshal(state)
}

func (s *Stream[S, E]) decodeState(data []byte) (S, error) {
	if s.unmarshal != nil {
		return s.unmarshal(data)
	}
	var state S
	err := json.Unmarshal(data, &state)
	return state, err
}

func (s *Stream[S, E]) ref(id string) store.StreamRef {
	return store.StreamRef{Type: s.typ, ID: id}
}

// current returns an event in its current shape.
func (s *Stream[S, E]) current(e E) E {
	if s.upcast == nil {
		return e
	}
	return s.upcast(e)
}

func (s *Stream[S, E]) encode(e E) (store.NewEvent, error) {
	return engine.EncodeEvent(s.oneof, e)
}

// decode reads a stored event, upcast.
func (s *Stream[S, E]) decode(r store.Record) (E, error) {
	var zero E
	e := zero.ProtoReflect().Type().New().Interface().(E)
	if err := proto.Unmarshal(r.Data, e); err != nil {
		return zero, fmt.Errorf("urdr: decoding %s version %d: %w", r.Stream, r.Version, err)
	}
	return s.current(e), nil
}

// noVersion asks foldAt for a stream's state before its first event.
const noVersion = ^uint64(0)

// foldAt is fold, with noVersion for the empty state. Unless fresh, the
// latest state (upTo 0) is built from the events the App keeps in memory
// when it has the stream's, which may be behind the database: cached
// reports that it was.
func (s *Stream[S, E]) foldAt(ctx context.Context, id string, upTo uint64, fresh bool) (state S, version uint64, cached bool, err error) {
	if upTo == noVersion {
		return state, 0, false, nil
	}
	if upTo == 0 && !fresh && s.cacheable() {
		if events, ok := s.app.cache.get(s.ref(id)); ok {
			state, version, err := s.foldEvents(id, events)
			return state, version, true, err
		}
	}
	state, version, err = s.foldKeeping(ctx, id, upTo, true, fresh)
	return state, version, false, err
}

// cacheable reports whether the App keeps the stream type's events in
// memory: not those of a type with snapshots, which are for streams too
// long to keep.
func (s *Stream[S, E]) cacheable() bool {
	return s.app.cache != nil && s.snapshotEvery == 0
}

// foldEvents builds a stream's state from its events from the first on,
// as stored.
func (s *Stream[S, E]) foldEvents(id string, events [][]byte) (S, uint64, error) {
	var state S
	ref := s.ref(id)
	for i, data := range events {
		e, err := s.decode(store.Record{Stream: ref, Version: uint64(i) + 1, Data: data})
		if err != nil {
			return state, 0, err
		}
		state = state.Apply(e)
	}
	return state, uint64(len(events)), nil
}

// fold builds a stream's state up to and including version upTo (every
// event when upTo is 0), from its latest snapshot when there is one,
// returning the state and its version. It keeps nothing in memory:
// queries do not read what the App keeps, which is for commands.
func (s *Stream[S, E]) fold(ctx context.Context, id string, upTo uint64) (S, uint64, error) {
	return s.foldKeeping(ctx, id, upTo, false, false)
}

// foldKeeping is fold, which with keep also has the App keep the latest
// state's events, when it keeps the stream type's and they are few
// enough: in place of the ones kept with replace, for a state read again
// because those may be wrong, or else unless more are kept.
func (s *Stream[S, E]) foldKeeping(ctx context.Context, id string, upTo uint64, keep, replace bool) (S, uint64, error) {
	var state S
	var version uint64
	ref := s.ref(id)
	st := s.app.engine.Store
	if s.snapshotEvery > 0 {
		snap, ok, err := st.LoadSnapshot(ctx, ref, s.snapshotVersion, upTo)
		if err != nil {
			return state, 0, err
		}
		if ok {
			if decoded, err := s.decodeState(snap.Data); err != nil {
				slog.WarnContext(ctx, "urdr: ignoring a snapshot that does not decode", "stream", ref, "err", err)
			} else {
				state, version = decoded, snap.Version
			}
		}
	}
	r := store.Range{After: version, DataOnly: true}
	if upTo != 0 {
		r.Before = upTo + 1
	}
	var kept [][]byte
	var size int64
	// Not what a transaction not committed yet reads: it may be rolled
	// back.
	keep = keep && upTo == 0 && s.cacheable() && !st.InTransaction(ctx)
	// Each event is applied as it is read, so a long stream is not held in
	// memory: one too long to keep is not.
	for r, err := range st.Load(ctx, ref, r) {
		if err != nil {
			return state, 0, err
		}
		e, err := s.decode(r)
		if err != nil {
			return state, 0, err
		}
		state = state.Apply(e)
		version = r.Version
		if keep {
			kept = append(kept, r.Data)
			size += eventSize(r.Data)
			if !s.app.cache.fits(size) {
				keep, kept = false, nil
			}
		}
	}
	if keep && uint64(len(kept)) == version {
		s.app.cache.put(ref, kept, replace)
	}
	return state, version, nil
}

// seed has the App keep a stream known to have no event yet, such as one
// whose id a command just made up, so that the command does not read it.
func (s *Stream[S, E]) seed(id string) {
	if s.cacheable() {
		s.app.cache.put(s.ref(id), nil, false)
	}
}

// appended adds the records a command appended to the stream to the
// events the App keeps of it.
func (s *Stream[S, E]) appended(ref store.StreamRef, records []store.Record) {
	if s.cacheable() {
		s.app.cache.appended(ref, records)
	}
}

// snapshot stores the state when the command crossed a snapshot interval.
func (s *Stream[S, E]) snapshot(ctx context.Context, ref store.StreamRef, before, version uint64, state S) {
	if s.snapshotEvery == 0 || version/s.snapshotEvery == before/s.snapshotEvery {
		return
	}
	data, err := s.encodeState(state)
	if err == nil {
		err = s.app.engine.Store.SaveSnapshot(ctx, ref, s.snapshotVersion, store.Snapshot{Version: version, Data: data})
	}
	if err != nil {
		slog.WarnContext(ctx, "urdr: storing a snapshot failed", "stream", ref, "err", err)
	}
}

// HistoryPage is a page of a stream's events, from History or
// HistoryBefore.
type HistoryPage[E proto.Message] struct {
	// Events are the page's events, upcast, in the order read.
	Events []Envelope[E]
	// Next is the version to pass to the same method for the next page: the
	// last event's version, or the version given when the page is empty.
	Next uint64
	// More is whether the stream had events past the page when it was read.
	More bool
}

// History returns a page of a stream's events after version after, in
// order: up to limit of them, or all when limit is 0 or less. A stream with
// no events has an empty page. Pass the page's Next as after to read the
// next one; it also finds the events appended since.
func (s *Stream[S, E]) History(ctx context.Context, id string, after uint64, limit int) (HistoryPage[E], error) {
	return s.history(ctx, id, after, store.Range{After: after, Limit: max(limit, 0)})
}

// HistoryBefore returns a page of up to limit events in newest-first order,
// strictly before the version (0 starts at the newest event). Pass the
// page's Next as before to read the next older page, until More is false;
// new appends do not shift these pages. limit must be positive.
func (s *Stream[S, E]) HistoryBefore(ctx context.Context, id string, before uint64, limit int) (HistoryPage[E], error) {
	if limit <= 0 || before > math.MaxInt64 {
		return HistoryPage[E]{}, connect.NewError(connect.CodeInvalidArgument, "history requires a positive limit and a version within the database range")
	}
	return s.history(ctx, id, before, store.Range{Before: before, Limit: limit, Newest: true})
}

// history returns the page of the stream's events in the range, reading one
// more event than the limit to know whether more remain.
func (s *Stream[S, E]) history(ctx context.Context, id string, from uint64, r store.Range) (HistoryPage[E], error) {
	limit := r.Limit
	if limit > 0 && limit < math.MaxInt {
		r.Limit++
	}
	records, err := store.Collect(s.app.engine.Store.Load(ctx, s.ref(id), r))
	if err != nil {
		return HistoryPage[E]{}, engine.Failure(err)
	}
	page := HistoryPage[E]{Next: from}
	if limit > 0 && len(records) > limit {
		records, page.More = records[:limit], true
	}
	page.Events = make([]Envelope[E], len(records))
	for i, rec := range records {
		event, err := s.decode(rec)
		if err != nil {
			return HistoryPage[E]{}, engine.Failure(err)
		}
		page.Events[i] = envelope(rec, event)
	}
	if n := len(page.Events); n > 0 {
		page.Next = page.Events[n-1].Version
	}
	return page, nil
}

// StateAt returns a stream's state at a version, or its current state when
// version is 0, and the version the state is at. A version the stream has
// not reached is NotFound.
func (s *Stream[S, E]) StateAt(ctx context.Context, id string, version uint64) (S, uint64, error) {
	state, at, err := s.fold(ctx, id, version)
	if err != nil {
		var zero S
		return zero, 0, engine.Failure(err)
	}
	if version > 0 && at < version {
		var zero S
		return zero, 0, connect.Errorf(connect.CodeNotFound, "%s has no version %d", s.ref(id), version)
	}
	return state, at, nil
}

// Delete deletes a stream's events and snapshots for good, e.g. to keep
// only what is still needed, or to forget a person. Commands on the stream
// are refused from then on (FailedPrecondition), so its id is not reused.
//
// Projections are not told: before deleting, have a command append the
// event that makes them remove the stream's rows (e.g. CartClosed). Delete
// is FailedPrecondition, deleting nothing, until every background
// projection and reactor has passed the stream's last event; subscribers
// that have not are not waited for and miss the events. On PostgreSQL,
// Delete waits for the commands running as it begins; when one of them
// appended to the stream, the stream may be left refusing commands with
// its events (FailedPrecondition too), which Delete called again deletes
// once the projections and reactors have passed them.
func (s *Stream[S, E]) Delete(ctx context.Context, id string) error {
	var followers []string
	for _, b := range s.app.background {
		followers = append(followers, b.name)
	}
	for _, r := range s.app.reactors {
		followers = append(followers, r.followerNames()...)
	}
	ctx, end := s.app.telemetry.start(ctx, "urdr.delete "+s.typ, streamAttr(s.ref(id).String()))
	err := s.app.engine.Store.Delete(ctx, s.ref(id), followers)
	end(err)
	s.app.cache.forget(s.ref(id))
	if errors.Is(err, store.ErrBehind) {
		return connect.Errorf(connect.CodeFailedPrecondition, "a projection or reactor has not passed the events of %s yet", s.ref(id))
	}
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

// streamType names the stream type, for urdrtest.React.
func (s *Stream[S, E]) streamType() string { return s.typ }
