package urdr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"slices"
	"sync/atomic"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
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
	app             *App
	typ             string
	oneof           protoreflect.OneofDescriptor
	upcast          func(E) E
	snapshotEvery   uint64
	snapshotVersion string
	marshal         func(S) ([]byte, error)
	unmarshal       func([]byte) (S, error)

	uniques []func(ref store.StreamRef, version uint64, ev store.NewEvent) (store.UniqueOp, bool, error)
}

// NewStream registers a stream type.
func NewStream[S State[S, E], E proto.Message](app *App, typ string) *Stream[S, E] {
	if app.remote != nil {
		if !slices.Contains(app.remote.types, typ) {
			panic(fmt.Sprintf("urdr: stream type %q is not served by the cluster, which serves %q", typ, app.remote.types))
		}
	}
	app.register("registering stream type " + typ)
	if t := reflect.TypeFor[S](); t.Kind() == reflect.Pointer || t.Kind() == reflect.Interface {
		panic(fmt.Sprintf("urdr: stream type %q has the state %v, whose zero value is nil; use a struct type", typ, t))
	}
	if _, ok := app.streams[typ]; ok {
		panic(fmt.Sprintf("urdr: stream type %q is already registered", typ))
	}
	oneof := unionOf(descriptorOf[E]())
	app.streams[typ] = oneof
	s := &Stream[S, E]{app: app, typ: typ, oneof: oneof}
	app.readables = append(app.readables, s)
	return s
}

func descriptorOf[M proto.Message]() protoreflect.MessageDescriptor {
	var zero M
	if any(zero) == nil {
		panic(fmt.Sprintf("urdr: %v is not a message type", reflect.TypeFor[M]()))
	}
	return zero.ProtoReflect().Descriptor()
}

func unionOf(desc protoreflect.MessageDescriptor) protoreflect.OneofDescriptor {
	oneofs := desc.Oneofs()
	if oneofs.Len() != 1 || oneofs.Get(0).IsSynthetic() || oneofs.Get(0).Fields().Len() != desc.Fields().Len() {
		panic(fmt.Sprintf("urdr: %s must hold its events in one oneof and nothing else", desc.FullName()))
	}
	return oneofs.Get(0)
}

// Upcast registers an upcaster rewriting stored events when read.
func (s *Stream[S, E]) Upcast(fn func(E) E) {
	s.app.register("Upcast of " + s.typ)
	s.upcast = fn
}

// SnapshotEvery stores snapshots every n versions under stateVersion.
func (s *Stream[S, E]) SnapshotEvery(n uint64, stateVersion string) {
	s.app.register("SnapshotEvery of " + s.typ)
	if n > 0 && (stateVersion == "" || len(stateVersion) > 512 || !utf8.ValidString(stateVersion)) {
		panic(fmt.Sprintf("urdr: SnapshotEvery of %s requires a valid stateVersion (1-512 UTF-8 bytes)", s.typ))
	}
	s.snapshotEvery = n
	s.snapshotVersion = stateVersion
}

// SnapshotWith sets custom snapshot serialization.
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

func (s *Stream[S, E]) current(e E) E {
	if s.upcast == nil {
		return e
	}
	return s.upcast(e)
}

func (s *Stream[S, E]) encode(e E) (store.NewEvent, error) {
	return engine.EncodeEvent(s.oneof, e)
}

func (s *Stream[S, E]) decode(r store.Record) (E, error) {
	// An upcaster may mutate its input. Always start from the stored bytes
	// when one is registered, even for events returned by Append.
	if dec, ok := r.Decoded.(E); ok && s.upcast == nil {
		return dec, nil
	}
	var zero E
	e := zero.ProtoReflect().Type().New().Interface().(E)
	if err := proto.Unmarshal(r.Data, e); err != nil {
		return zero, fmt.Errorf("urdr: decoding %s version %d: %w", r.Stream, r.Version, err)
	}
	return s.current(e), nil
}

func (s *Stream[S, E]) uniqueOps(ref store.StreamRef, afterVersion uint64, events []store.NewEvent) ([]store.UniqueOp, error) {
	var uniques []store.UniqueOp
	if len(s.uniques) > 0 && len(events) > 0 {
		startVer := afterVersion - uint64(len(events))
		for i, ev := range events {
			ver := startVer + uint64(i) + 1
			for _, ufn := range s.uniques {
				op, ok, err := ufn(ref, ver, ev)
				if err != nil {
					return nil, err
				}
				if ok {
					uniques = append(uniques, op)
				}
			}
		}
	}
	return uniques, nil
}

const noVersion = ^uint64(0)

// newStreamsInARow is how many streams in a row a command must have read
// and found without events before it takes the next stream the process
// does not keep for a new one. Measured on commands of whose streams not
// kept a share is new: with four, 1.48 database calls a command at nine in
// ten new and 1.86 at seven in ten, where eight gave 1.65 and 1.96, and 2.00
// at three in ten like reading first; with two, 2.05 there.
const newStreamsInARow = 4

// newStreams is what a command learned about one of its streams: how many
// in a row it read and found without events. A command that keeps creating
// streams then decides on a stream the process does not keep without
// reading it, as on a new one. Nothing depends on the guess being right: the
// state counts as kept state, which the append's version check refuses when
// the stream has events, and the command is then decided on those. One
// wrong guess, a round trip and a transaction rolled back, makes the
// command read first again.
type newStreams struct{ inARow atomic.Int32 }

func (n *newStreams) expected() bool { return n.inARow.Load() >= newStreamsInARow }

func (n *newStreams) read(version uint64) {
	if version > 0 {
		n.inARow.Store(0)
	} else if !n.expected() {
		n.inARow.Add(1)
	}
}

// foldAt returns the stream's state for a command: from what the process
// keeps, as of a new stream when the command expects one (cached is true
// for both), or from the database.
func (s *Stream[S, E]) foldAt(ctx context.Context, st store.Store, id string, upTo uint64, fresh bool, learned *newStreams) (state S, version uint64, cached bool, err error) {
	if upTo == noVersion {
		return state, 0, false, nil
	}
	if s.app.remote != nil {
		state, version, err = s.remoteFold(ctx, id, upTo)
		return state, version, false, err
	}
	// The state at a version, for a command sent again.
	if state, ok := s.keptAt(id, upTo); ok {
		return state, upTo, true, nil
	}
	if upTo == 0 && !fresh && s.cacheable() {
		kept, shared, ok := s.app.cache.get(s.ref(id))
		if ok && !shared {
			if state, version, err := s.foldKept(id, kept); err == nil {
				return state, version, true, nil
			}
		}
		if !ok && learned.expected() {
			return state, 0, true, nil
		}
	}
	state, version, err = s.foldKeeping(ctx, st, id, upTo, true, fresh)
	if err == nil && upTo == 0 {
		learned.read(version)
	}
	return state, version, false, err
}

// keptAt returns the stream's state at a version from the events the
// process keeps, when it keeps them up to there: the events up to a version
// do not change, so they serve even when the stream has more by now.
func (s *Stream[S, E]) keptAt(id string, version uint64) (state S, ok bool) {
	if version == 0 || !s.cacheable() {
		return state, false
	}
	kept, _, ok := s.app.cache.get(s.ref(id))
	if !ok || kept.base > version || version > kept.version() {
		return state, false
	}
	kept.events = kept.events[:version-kept.base]
	state, _, err := s.foldKept(id, kept)
	return state, err == nil
}

func (s *Stream[S, E]) cacheable() bool {
	return s.app.cache != nil
}

// foldKept folds the state the cache keeps: its snapshot, when it has one,
// and the events after it.
func (s *Stream[S, E]) foldKept(id string, kept cachedState) (S, uint64, error) {
	var state S
	if kept.base > 0 {
		decoded, err := s.decodeState(kept.snapshot)
		if err != nil {
			return state, 0, err
		}
		state = decoded
	}
	ref := s.ref(id)
	for i, ce := range kept.events {
		e, err := s.decode(store.Record{Stream: ref, Version: kept.base + uint64(i) + 1, Data: ce.data, Decoded: ce.decoded})
		if err != nil {
			return state, 0, err
		}
		state = state.Apply(e)
	}
	return state, kept.version(), nil
}

func (s *Stream[S, E]) fold(ctx context.Context, id string, upTo uint64) (S, uint64, error) {
	if s.app.remote != nil {
		return s.remoteFold(ctx, id, upTo)
	}
	return s.foldKeeping(ctx, s.app.engine.Store, id, upTo, false, false)
}

func (s *Stream[S, E]) foldKeeping(ctx context.Context, st store.Store, id string, upTo uint64, keep, replace bool) (S, uint64, error) {
	var state S
	var version uint64
	ref := s.ref(id)

	keep = keep && upTo == 0 && s.cacheable()
	var kept cachedState
	var size int64
	refreshed := false
	var refreshedAt uint64
	if keep && !replace {
		if cached, shared, ok := s.app.cache.get(ref); ok && shared {
			// Shared streams refresh the cached state by loading its tail before
			// deciding, avoiding a predictable failed append on every other process.
			if folded, v, err := s.foldKept(id, cached); err == nil {
				state, version, refreshed, refreshedAt = folded, v, true, v
				kept = cached
				kept.events = slices.Clone(cached.events)
				size = int64(len(kept.snapshot))
				for _, event := range kept.events {
					size += eventSize(event.data)
				}
			}
		}
	}
	if s.snapshotEvery > 0 && !refreshed {
		snap, ok, tail, err := st.LoadFromSnapshot(ctx, ref, s.snapshotVersion, upTo)
		if err != nil {
			return state, 0, err
		}
		from := ok
		if ok {
			decoded, derr := s.decodeState(snap.Data)
			if derr != nil {
				slog.WarnContext(ctx, "urdr: ignoring a snapshot that does not decode", "stream", ref, "err", derr)
				from = false
			} else {
				state, version = decoded, snap.Version
				kept = cachedState{base: snap.Version, snapshot: snap.Data}
			}
		}
		// Without a snapshot the tail holds all events from version 1; after
		// one that does not decode, the full event load below reads them.
		if from || !ok {
			for _, r := range tail {
				e, err := s.decode(r)
				if err != nil {
					return state, 0, err
				}
				state = state.Apply(e)
				version = r.Version
				if keep {
					kept.events = append(kept.events, cachedEvent{data: r.Data, decoded: e})
					size += eventSize(r.Data)
				}
			}
			if keep && kept.version() == version && s.app.cache.fits(ref, size+int64(len(kept.snapshot))) {
				s.app.cache.put(ref, kept, replace)
			}
			return state, version, nil
		}
	}
	r := store.Range{After: version, DataOnly: true}
	if upTo != 0 {
		r.Before = upTo + 1
	}
	for rec, err := range st.Load(ctx, ref, r) {
		if err != nil {
			return state, 0, err
		}
		e, err := s.decode(rec)
		if err != nil {
			return state, 0, err
		}
		state = state.Apply(e)
		version = rec.Version
		if keep {
			kept.events = append(kept.events, cachedEvent{data: rec.Data, decoded: e})
			size += eventSize(rec.Data)
			if !s.app.cache.fits(ref, size) {
				keep, kept = false, cachedState{}
			}
		}
	}
	if keep && kept.version() == version {
		s.app.cache.put(ref, kept, replace)
	}
	if refreshed {
		s.app.cache.refreshed(ref, version > refreshedAt)
	}
	return state, version, nil
}

func (s *Stream[S, E]) seed(id string) {
	if s.cacheable() {
		s.app.cache.put(s.ref(id), cachedState{}, false)
	}
}

func (s *Stream[S, E]) appended(ref store.StreamRef, records []store.Record) {
	if s.cacheable() {
		s.app.cache.appended(ref, records)
	}
}

func (s *Stream[S, E]) snapshotStateVersion() string {
	if s.snapshotEvery == 0 {
		return ""
	}
	return s.snapshotVersion
}

// snapshot returns the snapshot to store with the events that take the
// stream from the version before to version, in state: one whenever they
// pass a multiple of SnapshotEvery. The append stores it with the events.
func (s *Stream[S, E]) snapshot(ref store.StreamRef, before, version uint64, state S) []store.SnapshotWrite {
	if s.snapshotEvery == 0 || version/s.snapshotEvery == before/s.snapshotEvery {
		return nil
	}
	data, err := s.encodeState(state)
	if err != nil {
		slog.Warn("urdr: encoding a snapshot failed", "stream", ref, "err", err)
		return nil
	}
	return []store.SnapshotWrite{{Stream: ref, StateVersion: s.snapshotVersion, Snapshot: store.Snapshot{Version: version, Data: data}}}
}

// HistoryPage is a page of a stream's events.
type HistoryPage[E proto.Message] struct {
	Events []Envelope[E]
	Next   uint64
	More   bool
}

// History returns a page of a stream's events after version after.
func (s *Stream[S, E]) History(ctx context.Context, id string, after uint64, limit int) (HistoryPage[E], error) {
	return s.history(ctx, id, after, store.Range{After: after, Limit: max(limit, 0)})
}

// HistoryBefore returns up to limit events in newest-first order before version.
func (s *Stream[S, E]) HistoryBefore(ctx context.Context, id string, before uint64, limit int) (HistoryPage[E], error) {
	if limit <= 0 || before > math.MaxInt64 {
		return HistoryPage[E]{}, connect.NewError(connect.CodeInvalidArgument, "history requires a positive limit and a version within the database range")
	}
	return s.history(ctx, id, before, store.Range{Before: before, Limit: limit, Newest: true})
}

func (s *Stream[S, E]) history(ctx context.Context, id string, from uint64, r store.Range) (HistoryPage[E], error) {
	if s.app.remote != nil {
		if r.After > math.MaxInt64 {
			return HistoryPage[E]{Next: from}, nil
		}
		return s.remoteHistory(ctx, id, from, r)
	}
	limit := r.Limit
	if limit > 0 && limit < math.MaxInt {
		r.Limit++
	}
	records, err := store.Collect(s.app.engine.Store.Load(ctx, s.ref(id), r))
	if err != nil {
		return HistoryPage[E]{}, engine.Failure(err)
	}
	source, err := s.app.engine.Store.Source(ctx)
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
		rec.Source = source
		page.Events[i] = envelope(rec, event)
	}
	if n := len(page.Events); n > 0 {
		page.Next = page.Events[n-1].Version
	}
	return page, nil
}

// State returns a stream's current state and version.
func (s *Stream[S, E]) State(ctx context.Context, id string) (S, uint64, error) {
	return s.StateAt(ctx, id, 0)
}

// StateAt returns a stream's state at version (latest when 0).
func (s *Stream[S, E]) StateAt(ctx context.Context, id string, version uint64) (S, uint64, error) {
	if state, ok := s.keptAt(id, version); ok {
		return state, version, nil
	}
	state, at, err := s.fold(ctx, id, version)
	if version > 0 && connect.CodeOf(err) == connect.CodeOutOfRange {
		var zero S
		return zero, 0, connect.Errorf(connect.CodeNotFound, "%s has no version %d", s.ref(id), version)
	}
	if err != nil {
		var zero S
		return zero, 0, queryFailure(err)
	}
	if version > 0 && at < version {
		var zero S
		return zero, 0, connect.Errorf(connect.CodeNotFound, "%s has no version %d", s.ref(id), version)
	}
	return state, at, nil
}

// Delete permanently deletes a stream's events, snapshots, unique claims, and
// steps once every reactor has passed it.
func (s *Stream[S, E]) Delete(ctx context.Context, id string) error {
	if s.app.remote != nil && s.app.remote.cell == nil {
		return singleStoreError()
	}
	var followers []string
	for _, r := range s.app.reactors {
		followers = append(followers, r.name)
	}
	ctx, end := s.app.telemetry.start(ctx, "urdr.delete "+s.typ, streamAttr(s.ref(id).String()))
	if s.app.remote != nil {
		_, err := s.app.remote.cell.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: s.typ, StreamId: id, Reactors: followers}.Build())
		end(err)
		s.app.cache.forget(s.ref(id))
		return err
	}
	err := s.app.engine.Store.Delete(ctx, s.ref(id), followers)
	end(err)
	s.app.cache.forget(s.ref(id))
	if errors.Is(err, store.ErrBehind) {
		return connect.Errorf(connect.CodeFailedPrecondition, "a reactor has not passed the events of %s yet", s.ref(id))
	}
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

func (s *Stream[S, E]) streamType() string { return s.typ }
