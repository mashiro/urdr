package loadcart

import (
	"encoding/json"
	"testing"

	"connectrpc.com/connect/v2"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func TestSnapshotAndReplay(t *testing.T) {
	ctx := t.Context()
	var original State
	created, err := original.Create(ctx, &load.CreateCartRequest{})
	if err != nil || len(created) != 1 {
		t.Fatal(created, err)
	}
	original = original.Apply(created[0])
	if _, err := original.Create(ctx, &load.CreateCartRequest{}); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	add := func(c State, sku string, n int32) State {
		t.Helper()
		events, err := c.Add(ctx, load.AddItemRequest_builder{Sku: sku, Quantity: n}.Build())
		if err != nil || len(events) != 1 {
			t.Fatal(events, err)
		}
		return c.Apply(events[0])
	}
	original = add(original, "blue", 2)
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var next State
	if err := json.Unmarshal(data, &next); err != nil {
		t.Fatal(err)
	}
	next = add(next, "red", 5)
	next = add(next, "blue", 1)
	got, err := next.Get(ctx, &load.GetCartRequest{})
	if err != nil || len(got.GetLines()) != 2 || got.GetLines()["blue"] != 3 || got.GetLines()["red"] != 5 || next.Items != 8 {
		t.Fatal(got, err)
	}
	if len(original.Lines) != 1 || original.Lines["blue"] != 2 || original.Items != 2 {
		t.Fatal(original)
	}
	if fresh := add(State{}, "green", 2); fresh.Items != 2 || fresh.Lines["green"] != 2 {
		t.Fatal(fresh)
	}
}
