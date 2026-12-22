package urdr

import (
	"bytes"
	"testing"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestRequestHashExcludesOnlyTheCommandID(t *testing.T) {
	t.Parallel()
	c := Command[struct{}, *urdrv1.CommandOptions]{setCommandID: (*urdrv1.CommandOptions).SetCommandId}
	hash := func(id, payload string) []byte {
		t.Helper()
		req := urdrv1.CommandOptions_builder{Id: payload, CommandId: id}.Build()
		got, err := c.requestHash(req, appKey(id))
		if err != nil {
			t.Fatal(err)
		}
		if req.GetCommandId() != id {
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
