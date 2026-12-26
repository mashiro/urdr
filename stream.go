package urdr

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/operator"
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
	streamAccess
	app             *App
	typ             string
	oneof           protoreflect.OneofDescriptor
	upcast          func(E) E
	rules           eventRules
	snapshotEvery   uint64
	snapshotVersion string
	marshal         func(S) ([]byte, error)
	unmarshal       func([]byte) (S, error)

	uniques []func(ref store.StreamRef, version uint64, ev store.NewEvent) (store.UniqueOp, bool, error)
	lists   []streamList[S]
}

// NewStream registers a stream type. typ is part of every stored event, so
// never change it: under another name the stored streams are not found.
func NewStream[S State[S, E], E proto.Message](app *App, typ string) *Stream[S, E] {
	if !cellatomic.ValidName(typ) {
		panic(fmt.Sprintf("urdr: invalid stream type %q", typ))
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
	s.streamAccess = func() operator.Stream[DeleteOption] { return streamOperator[S, E]{s} }
	app.readables = append(app.readables, s)
	app.emits = append(app.emits, s.declared)
	app.eventProblem = append(app.eventProblem, s.eventProblem)
	app.claims[typ] = s.held
	app.appenders[typ] = s.append
	return s
}

// givenEvents is the command that stores the events of append. They can come from
// a later release.
const givenEvents = "urdr.Given"

// append stores events after the stream's last one, as commands deciding them
// would. A command holds a limited number of events, so many take several.
func (s *Stream[S, E]) append(ctx context.Context, id string, events []proto.Message) error {
	typed := make([]E, len(events))
	for i, m := range events {
		e, ok := m.(E)
		if !ok {
			return fmt.Errorf("the stream type %s holds %s, not %s", s.typ, s.oneof.Parent().FullName(), m.ProtoReflect().Descriptor().FullName())
		}
		// Execute would report it as an internal error.
		if _, err := s.encode(e); err != nil {
			return err
		}
		typed[i] = e
	}
	for part := range slices.Chunk(typed, 256) {
		c := onStream(s, func(*emptypb.Empty) string { return id },
			func(S, context.Context, *emptypb.Empty, struct{}) ([]E, error) {
				decided := make([]E, len(part))
				for i, e := range part {
					// An upcaster may change the event it gets.
					decided[i] = proto.Clone(e).(E)
				}
				return decided, nil
			})
		c.name = givenEvents
		if _, err := c.Execute(ctx, &emptypb.Empty{}); err != nil {
			return err
		}
	}
	return nil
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
	for i := range oneofs.Get(0).Fields().Len() {
		// The Cell compares the case with the one field that the data holds.
		if f := oneofs.Get(0).Fields().Get(i); f.Kind() != protoreflect.MessageKind {
			panic(fmt.Sprintf("urdr: %s must hold each event as a message, and %s is a %s", desc.FullName(), f.Name(), f.Kind()))
		}
	}
	return oneofs.Get(0)
}

// Upcast registers fn, which turns events of an older shape into today's each
// time they are read. The stored events stay as they are. fn can get an event
// that has today's shape.
//
// Change version whenever fn returns something else for a stored event. A
// Cell keeps to one version per stream type, because states, claims and
// required processing follow from it: with events stored, a new version takes
// effect by ops.BeginEmissionChange, and snapshots of another one are not used.
//
// Without options, the contract assumes that fn can turn any case into any
// other. WithSameCases and WithCaseChange say more, so that a later change
// closes fewer events.
func (s *Stream[S, E]) Upcast(version string, fn func(E) E, opts ...UpcastOption[E]) {
	s.app.register("Upcast of " + s.typ)
	if fn == nil || !cellatomic.ValidName(version) || len(version) > maxVersionName {
		panic(fmt.Sprintf("urdr: Upcast of %s requires a version (1-%d UTF-8 bytes) and a function", s.typ, maxVersionName))
	}
	var o UpcastOptions[E]
	for _, opt := range opts {
		opt(&o)
	}
	s.upcast, s.rules.conversion, s.rules.becomes = fn, version, o.becomes
}

// SnapshotEvery stores the state every n versions, so that reading a long
// stream does not begin at its first event. Without it, or with n 0, none is
// stored. Change stateVersion whenever the state type, what Apply does or the
// encoding changes: an older snapshot is used as it is otherwise. The version of
// Upcast counts by itself. If commands decide on a list of the stream (RowsBy), see
// WithSameRowsAsState.
func (s *Stream[S, E]) SnapshotEvery(n uint64, stateVersion string) {
	s.app.register("SnapshotEvery of " + s.typ)
	if n > 0 && (!cellatomic.ValidName(stateVersion) || len(stateVersion) > maxVersionName) {
		panic(fmt.Sprintf("urdr: SnapshotEvery of %s requires a valid stateVersion (1-%d UTF-8 bytes)", s.typ, maxVersionName))
	}
	s.snapshotEvery = n
	s.snapshotVersion = stateVersion
}

// SnapshotWith sets how snapshots are encoded. The default is JSON, which
// leaves out the state's unexported fields.
func (s *Stream[S, E]) SnapshotWith(marshal func(S) ([]byte, error), unmarshal func([]byte) (S, error)) {
	s.app.register("SnapshotWith of " + s.typ)
	s.marshal = marshal
	s.unmarshal = unmarshal
}

// caseSet has the field numbers of the event cases that a state comes from, in
// their order. An event that this release does not know has the number that it is
// stored with, and one that an upcaster drops the number from before.
type caseSet []int32

func (c caseSet) with(n int32) caseSet {
	i, known := slices.BinarySearch(c, n)
	if known {
		return c
	}
	return slices.Insert(slices.Clip(c), i, n) // Others may hold the former one.
}

func (c caseSet) withEvents(events []store.NewEvent) caseSet {
	for _, e := range events {
		c = c.with(e.Number)
	}
	return c
}

// caseOf returns the number of a decoded event for a caseSet. data is the stored
// event.
func (s *Stream[S, E]) caseOf(e E, data []byte) int32 {
	if f := e.ProtoReflect().WhichOneof(s.oneof); f != nil {
		return int32(f.Number())
	}
	n, _, _ := protowire.ConsumeTag(data)
	return int32(max(n, 0))
}

// misses returns the numbers of the events that this release does not know.
func (s *Stream[S, E]) misses(seen caseSet) []int32 {
	var out []int32
	for _, n := range seen {
		if s.oneof.Fields().ByNumber(protoreflect.FieldNumber(n)) == nil {
			out = append(out, n)
		}
	}
	return out
}

// pack returns a state for a snapshot. It says which events the state leaves out: a
// release that knows them would take it for the whole state.
func (s *Stream[S, E]) pack(state S, seen caseSet) ([]byte, error) {
	data, err := s.encodeState(state)
	if err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(v.FoldedState_builder{State: data, Cases: seen, LeftOut: s.misses(seen)}.Build())
}

// unpack returns the state of a snapshot that leaves out exactly the events that this
// release does not know. It cannot say what another release made of one of them.
func (s *Stream[S, E]) unpack(data []byte) (state S, seen caseSet, err error) {
	var folded v.FoldedState
	if err := proto.Unmarshal(data, &folded); err != nil {
		return state, nil, err
	}
	if !slices.Equal(s.misses(folded.GetCases()), folded.GetLeftOut()) {
		return state, nil, errOtherEvents
	}
	state, err = s.decodeState(folded.GetState())
	return state, folded.GetCases(), err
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

// conversion names how the stream converts stored events: empty for not at all.
func (s *Stream[S, E]) conversion() string { return s.rules.conversion }

func (s *Stream[S, E]) encode(e E) (store.NewEvent, error) {
	return engine.EncodeEvent(s.oneof, e)
}

// decode returns the event as today's code reads it. Each reader decodes for
// itself: an upcaster may change its input, so an event that it has seen must
// not get to it again. An event that this release does not know does not get to it at
// all: the upcaster could take it for another one, and nothing would tell that the
// state misses an event.
func (s *Stream[S, E]) decode(r store.Record) (E, error) {
	if dec, ok := r.Decoded.(E); ok && s.upcast == nil {
		return dec, nil
	}
	var zero E
	e := zero.ProtoReflect().Type().New().Interface().(E)
	if err := proto.Unmarshal(r.Data, e); err != nil {
		return zero, fmt.Errorf("urdr: decoding %s version %d: %w", r.Stream, r.Version, err)
	}
	if s.upcast == nil {
		return e, nil
	}
	before := e.ProtoReflect().WhichOneof(s.oneof)
	if before == nil {
		return e, nil
	}
	e = s.upcast(e)
	if !s.rules.allows(before, e.ProtoReflect().WhichOneof(s.oneof)) {
		return zero, fmt.Errorf("urdr: the upcaster %q changed the case %s of %s version %d in a way that its options do not name", s.rules.conversion, before.Name(), r.Stream, r.Version)
	}
	return e, nil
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

func (s *Stream[S, E]) foldAt(ctx context.Context, id string, upTo uint64) (state S, version uint64, seen caseSet, cached bool, err error) {
	if upTo == noVersion {
		return state, 0, nil, false, nil
	}
	return s.remoteFold(ctx, id, upTo)
}

// keptAt returns the stream's state at a version from the events the
// process keeps, when it keeps them up to there: the events up to a version
// do not change, so they serve even when the stream has more by now.
func (s *Stream[S, E]) keptAt(id string, version uint64) (state S, seen caseSet, ok bool) {
	if version == 0 || !s.cacheable() {
		return state, nil, false
	}
	kept, ok := s.app.cache.get(s.ref(id))
	if !ok || kept.base > version || version > kept.version() {
		return state, nil, false
	}
	kept.events = kept.events[:version-kept.base]
	state, _, seen, err := s.foldKept(id, kept)
	return state, seen, err == nil
}

func (s *Stream[S, E]) cacheable() bool {
	return s.app.cache != nil
}

// foldKept folds the state the cache keeps: its snapshot, when it has one,
// and the events after it.
func (s *Stream[S, E]) foldKept(id string, kept cachedState) (S, uint64, caseSet, error) {
	var state S
	var seen caseSet
	if kept.base > 0 {
		var err error
		if state, seen, err = s.unpack(kept.snapshot); err != nil {
			return state, 0, nil, err
		}
	}
	ref := s.ref(id)
	for i, ce := range kept.events {
		e, err := s.decode(store.Record{Stream: ref, Version: kept.base + uint64(i) + 1, Data: ce.data, Decoded: ce.decoded})
		if err != nil {
			return state, 0, nil, err
		}
		seen = seen.with(s.caseOf(e, ce.data))
		state = state.Apply(e)
	}
	return state, kept.version(), seen, nil
}

func (s *Stream[S, E]) seed(id string) {
	if s.cacheable() {
		s.app.cache.put(s.ref(id), cachedState{})
	}
}

// stateVersion is what the application calls its state, or empty without
// snapshots.
func (s *Stream[S, E]) stateVersion() string {
	if s.snapshotEvery == 0 {
		return ""
	}
	return s.snapshotVersion
}

func (s *Stream[S, E]) snapshotStateVersion() string {
	if s.snapshotEvery == 0 {
		return ""
	}
	if s.rules.conversion == "" {
		return s.snapshotVersion
	}
	return s.snapshotVersion + "\x1f" + s.rules.conversion
}

// snapshot returns the snapshot to store with the events that take the
// stream from the version before to state: one whenever they pass a
// multiple of SnapshotEvery. The append stores it with the events.
func (s *Stream[S, E]) snapshot(ref store.StreamRef, before uint64, seen caseSet, events []store.NewEvent, state S) []store.SnapshotWrite {
	version := before + uint64(len(events))
	if s.snapshotEvery == 0 || version/s.snapshotEvery == before/s.snapshotEvery {
		return nil
	}
	data, err := s.pack(state, seen.withEvents(events))
	if err != nil {
		slog.Warn("urdr: encoding a snapshot failed", "stream", ref, "err", err)
		return nil
	}
	return []store.SnapshotWrite{{Stream: ref, StateVersion: s.snapshotName(), Snapshot: store.Snapshot{Version: version, Data: data}}}
}

// HistoryPage is a page of a stream's events.
type HistoryPage[E proto.Message] struct {
	Events []Envelope[E]
	// Next is the version of the last event in Events, to pass as after to
	// History, or as before to HistoryBefore, for the next page.
	Next uint64
	// More is whether there is a next page.
	More bool
}

// History returns up to limit of a stream's events after version after, oldest
// first; 0 starts at the first event. A limit of 0 returns all of them.
func (s *Stream[S, E]) History(ctx context.Context, id string, after uint64, limit int) (HistoryPage[E], error) {
	return s.history(ctx, id, after, store.Range{After: after, Limit: max(limit, 0)})
}

// HistoryBefore returns up to limit events before version before, newest first;
// 0 starts at the latest event. The limit must be positive.
func (s *Stream[S, E]) HistoryBefore(ctx context.Context, id string, before uint64, limit int) (HistoryPage[E], error) {
	if limit <= 0 || before > math.MaxInt64 {
		return HistoryPage[E]{}, connect.NewError(connect.CodeInvalidArgument, "history requires a positive limit and a version within the database range")
	}
	return s.history(ctx, id, before, store.Range{Before: before, Limit: limit, Newest: true})
}

func (s *Stream[S, E]) history(ctx context.Context, id string, from uint64, r store.Range) (HistoryPage[E], error) {
	if r.After > math.MaxInt64 {
		return HistoryPage[E]{Next: from}, nil
	}
	page, err := s.remoteHistory(ctx, id, from, r)
	return page, undecided(err)
}

// State returns a stream's current state and version. A stream without events is
// no error: it has the zero state and version 0.
//
// In the Load of a command and in a handler, it fails with ReasonEventUnknown if
// the stream has an event that this release does not know and that matters
// (Ignorable). Elsewhere the state is what the events that it knows make of it.
func (s *Stream[S, E]) State(ctx context.Context, id string) (S, uint64, error) {
	return s.StateAt(ctx, id, 0)
}

// StateAt returns a stream's state at version, or the latest when it is 0, as
// State does. A version the stream has not reached is NotFound.
func (s *Stream[S, E]) StateAt(ctx context.Context, id string, version uint64) (S, uint64, error) {
	state, at, seen, err := s.stateAt(ctx, id, version)
	if err == nil && s.app.decides(ctx) {
		if err := s.knows(ctx, id, seen); err != nil {
			var zero S
			return zero, 0, err
		}
	}
	return state, at, err
}

func (s *Stream[S, E]) stateAt(ctx context.Context, id string, version uint64) (S, uint64, caseSet, error) {
	if state, seen, ok := s.keptAt(id, version); ok {
		return state, version, seen, nil
	}
	state, at, seen, _, err := s.remoteFold(ctx, id, version)
	if version > 0 && connect.CodeOf(err) == connect.CodeOutOfRange {
		var zero S
		return zero, 0, nil, connect.Errorf(connect.CodeNotFound, "%s has no version %d", s.ref(id), version)
	}
	if err != nil {
		var zero S
		return zero, 0, nil, queryFailure(err)
	}
	if version > 0 && at < version {
		var zero S
		return zero, 0, nil, connect.Errorf(connect.CodeNotFound, "%s has no version %d", s.ref(id), version)
	}
	return state, at, seen, nil
}

// DeleteOption configures one call to Stream.Delete.
type DeleteOption func(*deleteOptions)

type deleteOptions struct {
	ignored []string
}

// WithIgnoredSubscribers lets this deletion proceed without waiting for
// the named subscribers. They may permanently miss unread events.
func WithIgnoredSubscribers(names ...string) DeleteOption {
	names = slices.Clone(names)
	return func(o *deleteOptions) { o.ignored = append(o.ignored, names...) }
}

// Delete permanently deletes a stream's events, snapshots, unique claims, and
// steps once every started subscriber in the Cell and every group registered
// in this App has passed its last event, subject to WithIgnoredSubscribers.
//
// It erases in the Cell alone. It fails with FailedPrecondition while a scheduled
// command targets the stream or was scheduled by one of its events, for a stream
// that a tracked View applies, and when erasures are recorded in a ledger
// (WithErasureLedger). Use ops.BeginErasure then. A restore of the Cell from an
// earlier backup brings a deleted stream back.
func (s *Stream[S, E]) Delete(ctx context.Context, id string, opts ...DeleteOption) error {
	var o deleteOptions
	for _, opt := range opts {
		opt(&o)
	}
	if s.app.ledger != nil {
		return connect.NewError(connect.CodeFailedPrecondition, "this App records its erasures in a ledger, which a deletion would get around: use ops.BeginErasure")
	}
	var followers []string
	for _, r := range s.app.reactors {
		followers = append(followers, r.name)
	}
	ctx, end := s.app.telemetry.start(ctx, "urdr.delete "+s.typ, streamAttr(s.ref(id).String()))

	_, err := s.app.cell.DeleteStream(ctx, v.DeleteStreamRequest_builder{
		StreamType: s.typ, StreamId: id, Reactors: followers, IgnoredSubscribers: o.ignored,
	}.Build())
	end(err)
	s.app.cache.forgetStream(s.ref(id))
	return undecided(err)
}

func (s *Stream[S, E]) streamType() string { return s.typ }
