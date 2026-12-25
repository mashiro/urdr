package engine

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr/store"
)

// EncodeEvent encodes an event of a stream type, whose cases are the oneof:
// an event with no case set cannot be stored. It attaches Decoded so the
// unique claim handler avoids redundant unmarshaling.
func EncodeEvent(oneof protoreflect.OneofDescriptor, e proto.Message) (store.NewEvent, error) {
	field := e.ProtoReflect().WhichOneof(oneof)
	if field == nil {
		return store.NewEvent{}, fmt.Errorf("urdr: a %s has no event set", oneof.Parent().FullName())
	}
	data, err := proto.Marshal(e)
	if err != nil {
		return store.NewEvent{}, err
	}
	return store.NewEvent{Case: string(field.Name()), Number: int32(field.Number()), Data: data, Decoded: e}, nil
}

// EventAppender appends events to a stream of a registered type without a
// command of the application, for tests. Embedding it gives engine access
// without exposing a public App method.
type EventAppender func(ctx context.Context, streamType, id string, events []proto.Message) error

func (fn EventAppender) appender() EventAppender { return fn }

// Appender returns the event appender of an App.
func Appender(app interface{ appender() EventAppender }) EventAppender { return app.appender() }
