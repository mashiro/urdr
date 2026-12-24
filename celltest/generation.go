package celltest

import (
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// checkGroupGeneration covers a tracked View. Its progress belongs to one place
// in the application's database, and to one conversion of the stored events.
func checkGroupGeneration(t *testing.T, c urdr.Cell) {
	t.Helper()
	w := newWriter(t, c)
	handler := func(typ, conversion string) *v.GroupHandler {
		return v.GroupHandler_builder{StreamType: typ, EventUnion: "shop.v1.Event", Cases: []string{"added"}, Conversion: conversion}.Build()
	}
	contract := func(generation, conversion string) *v.GroupContract {
		return v.GroupContract_builder{View: true, Batch: true, Generation: generation, Handlers: []*v.GroupHandler{
			handler("cart", conversion), handler("stock", ""),
		}}.Build()
	}
	start := func(g *v.GroupContract) (string, error) {
		out, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "list@v1", Contract: g}.Build())
		return out.GetContractId(), err
	}
	id, err := start(contract("place", "rules"))
	if err != nil {
		t.Fatal(err)
	}
	if again, err := start(contract("place", "rules")); err != nil || again != id {
		t.Fatal("restart:", again, err)
	}
	for name, other := range map[string]*v.GroupContract{
		"another place":      contract("elsewhere", "rules"),
		"no place":           contract("", "rules"),
		"another conversion": contract("place", "others"),
		"no conversion":      contract("place", ""),
	} {
		if _, err := start(other); name != "no place" && !cellstate.Incompatible(err) || err == nil {
			t.Errorf("%s started: %v", name, err)
		}
	}
	action := v.GroupContract_builder{Generation: "place", Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "shop.v1.Event", Cases: []string{"added"}, ProcessingId: "mail"}.Build(),
	}}.Build()
	if _, err := start(action); err == nil {
		t.Error("an Action has a place for evidence")
	}
	// A worker over another place gets nothing to acknowledge.
	a, _, _ := w.streams()
	w.commit(writes{a, 1})
	other := cellstate.ContractID(contract("elsewhere", "rules"))
	for contract, want := range map[string]bool{other: false, id: true} {
		granted := false
		for range 2 * c.Shards() {
			d, err := c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "list@v1", ContractId: contract}.Build())
			if err != nil {
				t.Fatal(err)
			}
			granted = granted || d.GetGrant().GetGrantId() != ""
		}
		if granted != want {
			t.Errorf("a worker with the place's own contract = %v was granted = %v", want, granted)
		}
	}
}
