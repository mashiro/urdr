package main

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

// run generates the cart example's proto, changed by edit, and returns the
// generated files' content by name.
func run(t *testing.T, edit func(*descriptorpb.FileDescriptorProto)) (map[string]string, error) {
	t.Helper()
	var files []*descriptorpb.FileDescriptorProto
	seen := map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		imports := fd.Imports()
		for i := range imports.Len() {
			add(imports.Get(i).FileDescriptor)
		}
		files = append(files, protodesc.ToFileDescriptorProto(fd))
	}
	add(cartv1.File_cart_v1_cart_proto)
	cart := files[len(files)-1]
	edit(cart)
	req := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{cart.GetName()},
		Parameter:      proto.String("module=github.com/mashiro/urdr"),
		ProtoFile:      files,
	}
	gen, err := protogen.Options{}.New(req)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range gen.Files {
		if f.Generate {
			if err := generate(gen, f); err != nil {
				return nil, err
			}
		}
	}
	out := map[string]string{}
	for _, f := range gen.Response().GetFile() {
		out[f.GetName()] = f.GetContent()
	}
	return out, nil
}

func message(f *descriptorpb.FileDescriptorProto, name string) *descriptorpb.DescriptorProto {
	for _, m := range f.GetMessageType() {
		if m.GetName() == name {
			return m
		}
	}
	panic("no message " + name)
}

func commandOption(f *descriptorpb.FileDescriptorProto, rpc string) *urdrv1.CommandOptions {
	for _, m := range f.GetService()[0].GetMethod() {
		if m.GetName() == rpc {
			return proto.GetExtension(m.GetOptions(), urdrv1.E_Command).(*urdrv1.CommandOptions)
		}
	}
	panic("no rpc " + rpc)
}

func TestGeneratesTheExample(t *testing.T) {
	out, err := run(t, func(*descriptorpb.FileDescriptorProto) {})
	if err != nil {
		t.Fatal(err)
	}
	code := out["examples/cart/gen/cart/v1/cart.urdr.go"]
	for _, want := range []string{
		"func BindCartServiceCommands[S1, S2 any](",
		"func RespondAddItem[S any](",
		"func (b ItemAdded_builder) CartEvent() *CartEvent {",
		"func (x *ItemRemoved) CartEvent() *CartEvent {",
	} {
		if !strings.Contains(code, want) {
			t.Errorf("the generated code has no %q", want)
		}
	}
}

func TestAnEventUnionHoldsOnlyMessages(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		u := message(f, "CartEvent")
		u.Field = append(u.Field, &descriptorpb.FieldDescriptorProto{
			Name: proto.String("note"), Number: proto.Int32(9), JsonName: proto.String("note"),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			OneofIndex: proto.Int32(0),
		})
	})
	if err == nil || !strings.Contains(err.Error(), "an event is a message") {
		t.Errorf("err = %v, want one saying an event is a message", err)
	}
}

func TestAResponseFieldTheOptionNamesMustExist(t *testing.T) {
	_, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		commandOption(f, "AddItem").SetVersion("cart_version")
	})
	if err == nil || !strings.Contains(err.Error(), `no field "cart_version"`) {
		t.Errorf("err = %v, want one naming the missing field", err)
	}
}

func TestTheOptionNamesTheResponseFields(t *testing.T) {
	out, err := run(t, func(f *descriptorpb.FileDescriptorProto) {
		for _, name := range []string{"AddItemResponse", "RemoveItemResponse"} {
			fields := message(f, name).GetField()
			fields[0].Name, fields[0].JsonName = proto.String("cart_version"), proto.String("cartVersion")
		}
		commandOption(f, "AddItem").SetVersion("cart_version")
	})
	if err != nil {
		t.Fatal(err)
	}
	code := out["examples/cart/gen/cart/v1/cart.urdr.go"]
	if !strings.Contains(code, "res.SetCartVersion(r.Version)") {
		t.Error("RespondAddItem does not answer with cart_version")
	}
	// RemoveItem's response has no version field by default, so it gets no
	// Respond, and the service no Bind.
	if strings.Contains(code, "func RespondRemoveItem") || strings.Contains(code, "func BindCartServiceCommands") {
		t.Error("RemoveItem was given a Respond without a version field")
	}
}
