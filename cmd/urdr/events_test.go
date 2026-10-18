package main

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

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
