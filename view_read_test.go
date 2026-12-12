package urdr

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestDecodeViewRow(t *testing.T) {
	t.Parallel()
	empty, err := decodeViewRow[*wrapperspb.StringValue]("orders", "a", nil)
	if err != nil || empty == nil || empty.GetValue() != "" {
		t.Fatalf("empty protobuf row = %v, %v", empty, err)
	}
	invalid, err := decodeViewRow[*wrapperspb.StringValue]("orders", "b", []byte{0xff})
	if invalid != nil || err == nil || !strings.Contains(err.Error(), `view orders key "b"`) {
		t.Fatalf("corrupt row = %v, %v", invalid, err)
	}
}
