package urdr

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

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
	app   *App
	typ   string
	oneof protoreflect.OneofDescriptor
	// personal lists, by the union's case, the fields marked as personal
	// data.
	personal map[protoreflect.FieldNumber][]personalField
	upcast   func(E) E
	// snapshotEvery is 0 without snapshots.
	snapshotEvery   uint64
	snapshotVersion string
}

// NewStream registers a stream type. It panics when the type is already
// registered, E is not a message whose fields are all in one oneof, or a
// field is marked as personal data where it cannot be.
func NewStream[S State[S, E], E proto.Message](app *App, typ string) *Stream[S, E] {
	if app.streams[typ] {
		panic(fmt.Sprintf("urdr: stream type %q is already registered", typ))
	}
	var zero E
	desc := zero.ProtoReflect().Descriptor()
	oneofs := desc.Oneofs()
	if oneofs.Len() != 1 || oneofs.Get(0).IsSynthetic() || oneofs.Get(0).Fields().Len() != desc.Fields().Len() {
		panic(fmt.Sprintf("urdr: %s must hold its events in one oneof and nothing else", desc.FullName()))
	}
	personal, err := personalFields(oneofs.Get(0))
	if err != nil {
		panic(err.Error())
	}
	app.streams[typ] = true
	return &Stream[S, E]{app: app, typ: typ, oneof: oneofs.Get(0), personal: personal}
}

// Upcast makes every event of the stream type pass through fn when it is
// read: by the state, projections, reactors and subscriptions. It rewrites
// events stored in an older shape into the current one; what is stored
// stays as written.
func (s *Stream[S, E]) Upcast(fn func(E) E) {
	s.upcast = fn
}

// SnapshotEvery makes the stream type store its state every n versions, so
// loading a stream reads only the events after its latest snapshot. The
// state is stored as JSON, so its fields must be exported. stateVersion
// names the state type's shape: change it when the shape changes, and
// snapshots of other versions are ignored.
func (s *Stream[S, E]) SnapshotEvery(n uint64, stateVersion string) {
	s.snapshotEvery = n
	s.snapshotVersion = stateVersion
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

func (s *Stream[S, E]) encode(ctx context.Context, ref store.StreamRef, e E) (store.NewEvent, error) {
	field := e.ProtoReflect().WhichOneof(s.oneof)
	if field == nil {
		return store.NewEvent{}, fmt.Errorf("urdr: a %s has no event set", s.oneof.Parent().FullName())
	}
	if fields := s.personal[field.Number()]; len(fields) > 0 {
		sealed, err := s.seal(ctx, ref, e, field, fields)
		if err != nil {
			return store.NewEvent{}, err
		}
		e = sealed
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return store.NewEvent{}, err
	}
	return store.NewEvent{Case: string(field.Name()), Data: data}, nil
}

// decode reads a stored event: its personal data opened, or emptied for a
// forgotten subject, and the event upcast.
func (s *Stream[S, E]) decode(ctx context.Context, r store.Record) (E, error) {
	var zero E
	e := zero.ProtoReflect().Type().New().Interface().(E)
	if err := proto.Unmarshal(r.Data, e); err != nil {
		return zero, fmt.Errorf("urdr: decoding %s version %d: %w", r.Stream, r.Version, err)
	}
	if field := e.ProtoReflect().WhichOneof(s.oneof); field != nil {
		if fields := s.personal[field.Number()]; len(fields) > 0 {
			if err := s.open(ctx, r.Stream, e, field, fields); err != nil {
				return zero, fmt.Errorf("urdr: decoding %s version %d: %w", r.Stream, r.Version, err)
			}
		}
	}
	return s.current(e), nil
}

// fold builds a stream's state up to and including version upTo (every
// event when upTo is 0), from its latest snapshot when there is one,
// returning the state and its version.
func (s *Stream[S, E]) fold(ctx context.Context, id string, upTo uint64) (S, uint64, error) {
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
			if err := json.Unmarshal(snap.Data, &state); err != nil {
				slog.WarnContext(ctx, "urdr: ignoring a snapshot that does not decode", "stream", ref, "err", err)
				var zero S
				state = zero
			} else {
				version = snap.Version
			}
		}
	}
	records, err := st.Load(ctx, ref, version, upTo)
	if err != nil {
		return state, 0, err
	}
	for _, r := range records {
		e, err := s.decode(ctx, r)
		if err != nil {
			return state, 0, err
		}
		state = state.Apply(e)
		version = r.Version
	}
	return state, version, nil
}

// snapshot stores the state when the command crossed a snapshot interval.
func (s *Stream[S, E]) snapshot(ctx context.Context, ref store.StreamRef, before, version uint64, state S) {
	if s.snapshotEvery == 0 || version/s.snapshotEvery == before/s.snapshotEvery {
		return
	}
	data, err := json.Marshal(state)
	if err == nil {
		err = s.app.engine.Store.SaveSnapshot(ctx, ref, s.snapshotVersion, store.Snapshot{Version: version, Data: data})
	}
	if err != nil {
		slog.WarnContext(ctx, "urdr: storing a snapshot failed", "stream", ref, "err", err)
	}
}
