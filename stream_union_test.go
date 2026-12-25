package urdr

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// The Cell takes an event only as a message with a length. A union that would
// encode another way fails when it is registered, not when it stores events.
func TestAnEventUnionHoldsMessagesWithALength(t *testing.T) {
	for name, field := range map[string]string{
		"a message": `type: TYPE_MESSAGE type_name: ".shop.Union"`,
		"a group":   `type: TYPE_MESSAGE type_name: ".shop.Union" options { features { message_encoding: DELIMITED } }`,
		"a number":  `type: TYPE_INT64`,
	} {
		t.Run(name, func(t *testing.T) {
			file := new(descriptorpb.FileDescriptorProto)
			if err := prototext.Unmarshal([]byte(`name: "shop.proto" package: "shop" syntax: "editions" edition: EDITION_2023
				message_type { name: "Union" oneof_decl { name: "event" }
					field { name: "placed" number: 1 label: LABEL_OPTIONAL oneof_index: 0 `+field+` } }`), file); err != nil {
				t.Fatal(err)
			}
			desc, err := protodesc.NewFile(file, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				got, _ := recover().(string)
				if want := name != "a message"; want != strings.Contains(got, "as a message") {
					t.Fatalf("unionOf panicked with %q", got)
				}
			}()
			unionOf(desc.Messages().ByName("Union"))
		})
	}
}
