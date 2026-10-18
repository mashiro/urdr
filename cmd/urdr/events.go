package main

import (
	"context"
	"fmt"

	"connectrpc.com/grpcreflect/v2"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// eventTypes returns the event unions the events carry, built from the
// protos the application serves over gRPC reflection; nil when there are
// no events.
func (c *cli) eventTypes(ctx context.Context, events []*urdrv1.Event) (*dynamicpb.Types, error) {
	var names []protoreflect.FullName
	seen := map[protoreflect.FullName]bool{}
	for _, e := range events {
		name := e.GetEvent().MessageName()
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	stream := grpcreflect.NewClient(c.client(true)).NewStream(ctx)
	defer func() { _ = stream.Close() }()
	// The server sends the file that has the name, with the files it
	// imports that it has not sent on the stream yet, so the set ends up
	// holding every import.
	var set descriptorpb.FileDescriptorSet
	have := map[string]bool{}
	for _, name := range names {
		if !name.IsValid() {
			return nil, fmt.Errorf("an event's type %q is not a message name", name)
		}
		files, err := stream.FileContainingSymbol(name)
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			if !have[f.GetName()] {
				have[f.GetName()] = true
				set.File = append(set.File, f)
			}
		}
	}
	files, err := protodesc.NewFiles(&set)
	if err != nil {
		return nil, err
	}
	return dynamicpb.NewTypes(files), nil
}

// decodeEvent returns an event's union as JSON, or its type and size when
// types does not have it.
func decodeEvent(types *dynamicpb.Types, e *urdrv1.Event) string {
	a := e.GetEvent()
	if types != nil {
		if m, err := anypb.UnmarshalNew(a, proto.UnmarshalOptions{Resolver: types}); err == nil {
			if b, err := protojson.Marshal(m); err == nil {
				return string(b)
			}
		}
	}
	return fmt.Sprintf("%s (%d bytes)", a.MessageName(), len(a.GetValue()))
}
