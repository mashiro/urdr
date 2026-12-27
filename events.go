package urdr

import (
	"context"
	"encoding/json"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/store"
)

// casesOf returns the names of a union's cases.
func casesOf(oneof protoreflect.OneofDescriptor) map[string]bool {
	cases := map[string]bool{}
	fields := oneof.Fields()
	for i := range fields.Len() {
		cases[string(fields.Get(i).Name())] = true
	}
	return cases
}

// caseOf returns the name of the case a union holds, or "" for none.
func caseOf(m proto.Message, oneof protoreflect.OneofDescriptor) string {
	if f := m.ProtoReflect().WhichOneof(oneof); f != nil {
		return string(f.Name())
	}
	return ""
}

// Readable is a stream type whose streams an admin server reads: a
// *Stream.
type Readable interface {
	readable() exposure
}

// exposure is how an admin server reads a stream type's events and state.
type exposure struct {
	typ   string
	union string
	// decode returns a stored event's union, upcast.
	decode func(store.Record) (proto.Message, error)
	// state returns a stream's state at a version (the latest when 0) in
	// JSON, the state before that version's event (the initial state for
	// version 1), and the version it is at.
	state func(ctx context.Context, id string, version uint64) (json, previous string, at uint64, err error)
}

func (s *Stream[S, E]) readable() exposure {
	return exposure{
		typ:    s.typ,
		union:  string(s.oneof.Parent().FullName()),
		decode: func(r store.Record) (proto.Message, error) { return s.decode(r) },
		state: func(ctx context.Context, id string, version uint64) (string, string, uint64, error) {
			state, at, err := s.StateAt(ctx, id, version)
			if err != nil {
				return "", "", 0, err
			}
			if at == 0 {
				return "", "", 0, connect.Errorf(connect.CodeNotFound, "%s has no events", s.ref(id))
			}
			var before S
			if at > 1 {
				if before, _, err = s.StateAt(ctx, id, at-1); err != nil {
					return "", "", 0, err
				}
			}
			out, err := s.statesJSON(id, state, before)
			if err != nil {
				return "", "", 0, err
			}
			return out[0], out[1], at, nil
		},
	}
}

// statesJSON returns a stream's states in JSON, each the same way, so that
// they compare: the snapshots' encoding when it is JSON for every one,
// which shows what encoding/json cannot, such as a proto message's fields,
// and encoding/json's otherwise.
func (s *Stream[S, E]) statesJSON(id string, states ...S) ([]string, error) {
	out := make([]string, len(states))
	for i, state := range states {
		data, err := s.encodeState(state)
		if err != nil || !json.Valid(data) {
			out = nil
			break
		}
		out[i] = string(data)
	}
	if out != nil {
		return out, nil
	}
	out = make([]string, len(states))
	for i, state := range states {
		data, err := json.Marshal(state)
		if err != nil {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s's state does not encode as JSON: %v", s.ref(id), err)
		}
		out[i] = string(data)
	}
	return out, nil
}

// admin returns a stored event as AdminService returns it: with its
// union, upcast, as JSON, or as stored and without JSON when it does not
// decode, so that one bad event does not hide the others.
func (x exposure) admin(r store.Record) *urdrv1.AdminEvent {
	e, err := x.decode(r)
	if err != nil {
		return urdrv1.AdminEvent_builder{Event: x.event(r, r.Data)}.Build()
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return urdrv1.AdminEvent_builder{Event: x.event(r, r.Data)}.Build()
	}
	json, err := adminsvc.JSON(e, nil)
	if err != nil {
		return urdrv1.AdminEvent_builder{Event: x.event(r, data), Upcast: true}.Build()
	}
	return urdrv1.AdminEvent_builder{Event: x.event(r, data), Json: json, Upcast: true}.Build()
}

// event returns a stored event, with its union encoded as data, as the
// urdr.v1.Event the admin server returns.
func (x exposure) event(r store.Record, data []byte) *urdrv1.Event {
	return adminsvc.EventOf(r, x.union, data)
}
