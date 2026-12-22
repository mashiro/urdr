package urdr

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/types/known/anypb"
)

func TestRequestHashExcludesOnlyTheCommandID(t *testing.T) {
	t.Parallel()
	// Any stands for a request: its type URL is the command id.
	c := Command[struct{}, *anypb.Any]{setCommandID: func(req *anypb.Any, id string) { req.TypeUrl = id }}
	hash := func(id, payload string) []byte {
		t.Helper()
		req := &anypb.Any{TypeUrl: id, Value: []byte(payload)}
		got, err := c.requestHash(req, appKey(id))
		if err != nil {
			t.Fatal(err)
		}
		if req.GetTypeUrl() != id {
			t.Fatal("hashing modified the caller's request")
		}
		return got
	}
	first := hash("first", "a")
	if !bytes.Equal(first, hash("second", "a")) || bytes.Equal(first, hash("first", "b")) {
		t.Fatal("hash must ignore the command id and include the rest of the request")
	}
	if got, err := c.requestHash(nil, ""); err != nil || got != nil {
		t.Fatalf("unkeyed command hash = %x, %v", got, err)
	}
}
