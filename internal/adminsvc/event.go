package adminsvc

import (
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// EventOf returns a stored event as the urdr.v1.Event others get, with
// data, the event encoded as a message of the union, in an Any.
func EventOf(r store.Record, union string, data []byte) *urdrv1.Event {
	key := r.Key().String()
	if r.RemotePosition != "" {
		key = r.RemotePosition
	} else if r.Source != "" {
		key = store.ScopePosition(r.Source, key)
	}
	return urdrv1.Event_builder{
		StreamType: r.Stream.Type,
		StreamId:   r.Stream.ID,
		Version:    r.Version,
		EventKey:   key,
		RecordedAt: timestamppb.New(r.RecordedAt),
		Event:      &anypb.Any{TypeUrl: "type.googleapis.com/" + union, Value: data},
		Metadata: urdrv1.Metadata_builder{
			Command:       r.Metadata.Command,
			RunId:         r.Metadata.RunID,
			CausedBy:      r.Metadata.CausedBy.String(),
			CorrelationId: r.Metadata.CorrelationID,
			Actor:         r.Metadata.Actor,
		}.Build(),
	}.Build()
}

// JSON returns an event's union in proto3 JSON, with Any resolved by the
// resolver (the global registry when it is nil), or nothing when it has a
// case or a field its descriptor does not have (an event a newer process
// appended), which JSON would leave out.
func JSON(m proto.Message, resolver Resolver) (string, error) {
	if hasUnknown(m, resolver) {
		return "", nil
	}
	b, err := protojson.MarshalOptions{EmitDefaultValues: true, Resolver: resolver}.Marshal(m)
	return string(b), err
}

// Resolver finds the message and extension types an Any names.
type Resolver interface {
	protoregistry.MessageTypeResolver
	protoregistry.ExtensionTypeResolver
}

// hasUnknown reports whether m, or a message in it (in an Any the
// resolver finds too), has fields its descriptor does not have.
func hasUnknown(m proto.Message, resolver Resolver) bool {
	var opts protorange.Options
	if resolver != nil {
		opts.Resolver = resolver
	}
	var unknown bool
	_ = opts.Range(m.ProtoReflect(), func(v protopath.Values) error {
		if m, ok := v.Index(-1).Value.Interface().(protoreflect.Message); ok && len(m.GetUnknown()) > 0 {
			unknown = true
			return protorange.Terminate
		}
		return nil
	}, nil)
	return unknown
}
