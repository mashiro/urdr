package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"connectrpc.com/connect/v2"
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
// no events. The error says which unions it could not build, and why.
func (c *cli) eventTypes(ctx context.Context, events []*urdrv1.Event) (*dynamicpb.Types, error) {
	var names []protoreflect.FullName
	var errs []error
	seen := map[string]bool{}
	for _, e := range events {
		url := e.GetEvent().GetTypeUrl()
		if seen[url] {
			continue
		}
		seen[url] = true
		if name := e.GetEvent().MessageName(); name.IsValid() {
			names = append(names, name)
		} else {
			errs = append(errs, fmt.Errorf("the event type %q is not a message's", url))
		}
	}
	if len(names) == 0 {
		return nil, errors.Join(errs...)
	}
	stream := grpcreflect.NewClient(c.client(true)).NewStream(ctx)
	defer func() { _ = stream.Close() }()
	// The server sends the file that has the name, with the files it
	// imports that it has not sent on the stream yet, so the set ends up
	// holding every import.
	var set descriptorpb.FileDescriptorSet
	have := map[string]bool{}
	for _, name := range names {
		files, err := stream.FileContainingSymbol(name)
		if grpcreflect.IsReflectionStreamBroken(err) {
			// Build the types read so far.
			errs = append(errs, c.reflectionFailed(err))
			break
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("reading the proto of %s over gRPC reflection: %w", name, err))
			continue
		}
		for _, f := range files {
			if !have[f.GetName()] {
				have[f.GetName()] = true
				set.File = append(set.File, f)
			}
		}
	}
	if len(set.File) == 0 {
		return nil, errors.Join(errs...)
	}
	// A type whose imports are missing does not decode; the others do.
	files, err := protodesc.FileOptions{AllowUnresolvable: true}.NewFiles(&set)
	if err != nil {
		return nil, errors.Join(append(errs, fmt.Errorf("the protos read over gRPC reflection: %w", err))...)
	}
	return dynamicpb.NewTypes(files), errors.Join(errs...)
}

// reflectionFailed says that reading over gRPC reflection failed, and what
// it needs when it could not connect.
func (c *cli) reflectionFailed(err error) error {
	if code := connect.CodeOf(err); code == connect.CodeUnavailable || code == connect.CodeUnknown || code == connect.CodeInternal {
		return fmt.Errorf("reading the protos over gRPC reflection, which needs HTTP/2 (to an http:// address, without TLS, as app.Serve serves it): %w", err)
	}
	return fmt.Errorf("reading the protos over gRPC reflection: %w", err)
}

// decodeEvent returns an event's union as JSON, or its type and size when
// types does not have it.
func decodeEvent(types *dynamicpb.Types, e *urdrv1.Event) string {
	a := e.GetEvent()
	if types != nil {
		if m, err := anypb.UnmarshalNew(a, proto.UnmarshalOptions{Resolver: types}); err == nil {
			if b, err := (protojson.MarshalOptions{Resolver: types}).Marshal(m); err == nil {
				return compact(b)
			}
		}
	}
	return fmt.Sprintf("%s (%d bytes)", a.GetTypeUrl(), len(a.GetValue()))
}

// compact returns JSON without the spaces protojson adds at random.
func compact(b []byte) string {
	var out bytes.Buffer
	if err := json.Compact(&out, b); err != nil {
		return string(b)
	}
	return out.String()
}
