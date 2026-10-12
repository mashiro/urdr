package urdr

import (
	"context"
	"fmt"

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
}

// NewStream registers a stream type. It panics when the type is already
// registered or E is not a message whose fields are all in one oneof.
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
	app.streams[typ] = true
	return &Stream[S, E]{app: app, typ: typ, oneof: oneofs.Get(0)}
}

func (s *Stream[S, E]) ref(id string) store.StreamRef {
	return store.StreamRef{Type: s.typ, ID: id}
}

func (s *Stream[S, E]) encode(e E) (store.NewEvent, error) {
	field := e.ProtoReflect().WhichOneof(s.oneof)
	if field == nil {
		return store.NewEvent{}, fmt.Errorf("urdr: a %s has no event set", s.oneof.Parent().FullName())
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return store.NewEvent{}, err
	}
	return store.NewEvent{Case: string(field.Name()), Data: data}, nil
}

func (s *Stream[S, E]) decode(r store.Record) (E, error) {
	var zero E
	e := zero.ProtoReflect().Type().New().Interface().(E)
	if err := proto.Unmarshal(r.Data, e); err != nil {
		return zero, fmt.Errorf("urdr: decoding %s version %d: %w", r.Stream, r.Version, err)
	}
	return e, nil
}

// fold builds a stream's state up to and including version upTo (every
// event when upTo is 0), returning the state and its version.
func (s *Stream[S, E]) fold(ctx context.Context, id string, upTo uint64) (S, uint64, error) {
	var state S
	records, err := s.app.engine.Store.Load(ctx, s.ref(id), upTo)
	if err != nil {
		return state, 0, err
	}
	var version uint64
	for _, r := range records {
		e, err := s.decode(r)
		if err != nil {
			return state, 0, err
		}
		state = state.Apply(e)
		version = r.Version
	}
	return state, version, nil
}
