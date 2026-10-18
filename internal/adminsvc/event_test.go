package adminsvc_test

import (
	"testing"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/mashiro/urdr/internal/adminsvc"
)

func TestJSONIsEmptyForUnknownFieldsInAnAnyTheResolverFinds(t *testing.T) {
	t.Parallel()
	// x.Outer holds an Any; x.Inner is known only to the resolver, as a
	// type is that only the recorded descriptors have.
	var file descriptorpb.FileDescriptorProto
	if err := prototext.Unmarshal([]byte(`
		name: "x.proto" package: "x" syntax: "proto3" dependency: "google/protobuf/any.proto"
		message_type { name: "Inner" field { name: "a" json_name: "a" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL } }
		message_type { name: "Outer" field { name: "p" json_name: "p" number: 1 type: TYPE_MESSAGE type_name: ".google.protobuf.Any" label: LABEL_OPTIONAL } }
	`), &file); err != nil {
		t.Fatal(err)
	}
	fd, err := protodesc.NewFile(&file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	files := new(protoregistry.Files)
	if err := files.RegisterFile(fd); err != nil {
		t.Fatal(err)
	}
	types := dynamicpb.NewTypes(files)
	outer := func(inner []byte) proto.Message {
		m := dynamicpb.NewMessage(fd.Messages().ByName("Outer"))
		a := &anypb.Any{TypeUrl: "type.googleapis.com/x.Inner", Value: inner}
		m.Set(fd.Messages().ByName("Outer").Fields().ByName("p"), protoreflect.ValueOfMessage(a.ProtoReflect()))
		return m
	}
	known := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "hi")

	got, err := adminsvc.JSON(outer(known), types)
	if err != nil || got == "" {
		t.Fatalf("JSON of known fields = %q, %v; want the JSON", got, err)
	}
	withUnknown := protowire.AppendVarint(protowire.AppendTag(known, 2, protowire.VarintType), 1)
	if got, err := adminsvc.JSON(outer(withUnknown), types); err != nil || got != "" {
		t.Errorf("JSON with an unknown field in the Any = %q, %v; want none", got, err)
	}
}
