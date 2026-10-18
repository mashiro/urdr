package main

import (
	"io"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	urdrtestv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func TestAFileThatDoesNotBuildFailsAlone(t *testing.T) {
	t.Parallel()
	// account.proto without the files it imports, which this program has,
	// and a file importing one nobody has.
	account := protodesc.ToFileDescriptorProto(urdrtestv1.File_urdrtest_v1_account_proto)
	orphan := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("orphan.proto"),
		Package:    proto.String("orphan"),
		Dependency: []string{"missing.proto"},
	}
	b := &fileBuilder{
		received: map[string]*descriptorpb.FileDescriptorProto{account.GetName(): account, orphan.GetName(): orphan},
		files:    new(protoregistry.Files),
		failed:   map[string]error{},
	}
	if err := b.build("orphan.proto"); err == nil || !strings.Contains(err.Error(), "missing.proto was not sent") {
		t.Errorf("building orphan.proto = %v, want missing.proto not sent", err)
	}
	if err := b.build(account.GetName()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.files.FindDescriptorByName("urdrtest.v1.AccountEvent"); err != nil {
		t.Error(err)
	}
}

func TestAWellKnownTypeIsTheOneCompiledIn(t *testing.T) {
	t.Parallel()
	// An event with a Timestamp, from a server that sends no
	// timestamp.proto, and from one that sends a Timestamp of another shape.
	ev := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("ev.proto"),
		Package:    proto.String("ev"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/timestamp.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Happened"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:     proto.String("at"),
				JsonName: proto.String("at"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
				TypeName: proto.String(".google.protobuf.Timestamp"),
			}},
		}},
	}
	other := protodesc.ToFileDescriptorProto(timestamppb.File_google_protobuf_timestamp_proto)
	other.GetMessageType()[0].Field = other.GetMessageType()[0].Field[:1]
	// at = 2026-01-01T00:00:00Z
	value := protowire.AppendTag(nil, 1, protowire.BytesType)
	value = protowire.AppendBytes(value, protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 1767225600))
	e := urdrv1.Event_builder{Event: &anypb.Any{TypeUrl: "type.googleapis.com/ev.Happened", Value: value}}.Build()
	for _, received := range [][]*descriptorpb.FileDescriptorProto{{ev}, {ev, other}} {
		b := &fileBuilder{received: map[string]*descriptorpb.FileDescriptorProto{}, files: new(protoregistry.Files), failed: map[string]error{}}
		for _, f := range received {
			b.received[f.GetName()] = f
		}
		if err := b.build("ev.proto"); err != nil {
			t.Fatal(err)
		}
		if got, want := decodeEvent(dynamicpb.NewTypes(b.files), e), `{"at":"2026-01-01T00:00:00Z"}`; got != want {
			t.Errorf("decoded %q, want %q", got, want)
		}
	}
}

func TestAnImportCycleEnds(t *testing.T) {
	t.Parallel()
	b := &fileBuilder{received: map[string]*descriptorpb.FileDescriptorProto{
		"a.proto": {Name: proto.String("a.proto"), Package: proto.String("a"), Dependency: []string{"b.proto"}},
		"b.proto": {Name: proto.String("b.proto"), Package: proto.String("b"), Dependency: []string{"a.proto"}},
	}, files: new(protoregistry.Files), failed: map[string]error{}}
	if err := b.build("a.proto"); err == nil || !strings.Contains(err.Error(), "a.proto imports itself") {
		t.Errorf("building a.proto = %v, want the cycle", err)
	}
	if err := b.build("b.proto"); err == nil {
		t.Error("building b.proto succeeded")
	}
}

func TestAWellKnownTypeOfAnotherShapeIsShownUndecoded(t *testing.T) {
	t.Parallel()
	// google.protobuf.StringValue without its field, in a file of the
	// server's own, which protojson panics on.
	odd := &descriptorpb.FileDescriptorProto{
		Name:        proto.String("odd/wkt.proto"),
		Package:     proto.String("google.protobuf"),
		Syntax:      proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("StringValue")}},
	}
	ev := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("ev.proto"),
		Package:    proto.String("ev"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"odd/wkt.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Happened"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:     proto.String("s"),
				JsonName: proto.String("s"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
				TypeName: proto.String(".google.protobuf.StringValue"),
			}},
		}},
	}
	b := &fileBuilder{received: map[string]*descriptorpb.FileDescriptorProto{"odd/wkt.proto": odd, "ev.proto": ev},
		files: new(protoregistry.Files), failed: map[string]error{}}
	if err := b.build("ev.proto"); err != nil {
		t.Fatal(err)
	}
	types := dynamicpb.NewTypes(b.files)
	e := urdrv1.Event_builder{Event: &anypb.Any{TypeUrl: "type.googleapis.com/ev.Happened", Value: []byte{10, 0}}}.Build()
	if got, want := decodeEvent(types, e), "type.googleapis.com/ev.Happened (2 bytes)"; got != want {
		t.Errorf("decoded %q, want %q", got, want)
	}
	c := &cli{stdout: io.Discard}
	res := urdrv1.ReadStreamResponse_builder{Events: []*urdrv1.Event{e}}.Build()
	if err := c.printJSON(res, protojson.MarshalOptions{Resolver: types}); err == nil {
		t.Error("printJSON succeeded")
	}
}
