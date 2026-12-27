package celltest

import (
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// checkRestoredStep restores a backup with an event that an Action has not
// handled. Once an operator resumes the Action, it can record a step for it.
func checkRestoredStep(t *testing.T, s Storage) {
	const name = "points"
	w := restored{s, t}.open()
	sub, err := w.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, FromNow: new(true), Contract: v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "earn"}.Build(),
	}}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	w.commit(writes{"a", 1})
	position := w.records("a")[0].GetPosition()

	r := restored{s.Backup(t)(), t}
	r.restart()
	w = r.open()
	w.held(name)
	w.resume(name)
	d, err := w.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId()}.Build())
	if err != nil || len(d.GetGrant().GetRecords()) != 1 {
		t.Fatalf("%v, %v after the resume, want the event", d, err)
	}
	id := d.GetGrant().GetGrantId()
	if out, err := w.RecordEffect(t.Context(), stepRequest(name, id, position, w.Epoch(), "earn", "charge")); err != nil || string(out.GetStepValue()) != name {
		t.Fatalf("a step for an event from before the restore: %v, %v", out, err)
	}
	if _, err := w.Ack(t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); err != nil {
		t.Fatal(err)
	}
}
