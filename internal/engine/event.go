package engine

import (
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/store"
)

// EncodeEvent encodes an event of a stream type, whose cases are the oneof:
// an event with no case set cannot be stored. It attaches Decoded so inline
// views and the state cache avoid redundant unmarshaling.
func EncodeEvent(oneof protoreflect.OneofDescriptor, e proto.Message) (store.NewEvent, error) {
	field := e.ProtoReflect().WhichOneof(oneof)
	if field == nil {
		return store.NewEvent{}, fmt.Errorf("urdr: a %s has no event set", oneof.Parent().FullName())
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return store.NewEvent{}, err
	}
	return store.NewEvent{Case: string(field.Name()), Data: data, Decoded: e}, nil
}
