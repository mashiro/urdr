package celltest

import (
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// sending is one tracked send of an Action whose outcome nobody recorded.
type sending struct {
	name, contract, processingID, grant string
	send                                *v.EffectSend
}

func startSending(t *testing.T, c urdr.Cell, name, processingID string) *sending {
	t.Helper()
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: processingID, OptionalProcessing: true}.Build(),
	}}.Build()
	sub, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return &sending{name: name, contract: sub.GetContractId(), processingID: processingID}
}

// begin takes the event and starts its send. The answer gets lost.
func (s *sending) begin(t *testing.T, c urdr.Cell, position string) {
	t.Helper()
	d := s.pull(t, c)
	if len(d.GetGrant().GetRecords()) != 1 {
		t.Fatalf("%s got %v", s.name, d)
	}
	s.grant = d.GetGrant().GetGrantId()
	r := effectRequestOf(s.name, s.grant, position, c.Epoch(), s.processingID)
	if out, err := c.RecordEffect(t.Context(), r); err != nil || !out.GetStarted() {
		t.Fatalf("the first attempt of %s: %v, %v", s.name, out, err)
	}
	s.send = r.GetSend()
}

func (s *sending) pull(t *testing.T, c urdr.Cell) *v.PullDeliveryResponse {
	t.Helper()
	d, err := c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: s.name, ContractId: s.contract}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// openSends returns the attempts of the unresolved sends by subscriber.
func openSends(t *testing.T, c urdr.Cell) map[string]uint64 {
	t.Helper()
	page, err := cellstate.PendingSends(t.Context(), c, &v.ListPendingSendsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]uint64{}
	for _, s := range page.GetSends() {
		out[s.GetSubscriber()] = s.GetAttempt()
	}
	return out
}

// goOn sends again for the event after a restore, and records the decision. record
// tells whether the backup has the record of the first attempt.
func (s *sending) goOn(t *testing.T, c urdr.Cell, record bool) {
	t.Helper()
	d := s.pull(t, c)
	if len(d.GetGrant().GetRecords()) != 1 {
		t.Fatalf("%s got %v after it was resumed, want the event again", s.name, d)
	}
	r := v.RecordEffectRequest_builder{Subscriber: s.name, GrantId: d.GetGrant().GetGrantId(), SourceEpoch: c.Epoch(), Send: s.send}.Build()
	if record {
		if out, err := c.RecordEffect(t.Context(), r); err != nil || out.GetStarted() || out.GetRecord().GetAttempt() != 1 {
			t.Fatalf("the attempt from before the restore: %v, %v", out, err)
		}
		r.SetAfter(1)
	}
	if out, err := c.RecordEffect(t.Context(), r); err != nil || !out.GetStarted() {
		t.Fatalf("%s sends again: %v, %v", s.name, out, err)
	}
	r.SetAfter(r.GetAfter() + 1)
	r.SetDecision(decided(s.send))
	if _, err := c.RecordEffect(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Ack(t.Context(), v.AckRequest_builder{Subscriber: s.name, GrantId: r.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
}

// checkRestoredSends restores a backup with one of two sends for an event. Once an
// operator resumes their Actions, the event goes on for both.
func checkRestoredSends(t *testing.T, s Storage) {
	w := restored{s, t}.open()
	known, lost := startSending(t, w, "payments", "pay"), startSending(t, w, "points", "earn")
	w.commit(writes{"a", 1})
	position := w.records("a")[0].GetPosition()
	known.begin(t, w, position)
	restore := s.Backup(t)
	lost.begin(t, restored{s, t}.open(), position) // The copy can end older connections.
	step := v.ActionStep_builder{Position: position, ProcessingId: "earn", Name: "choose", Value: []byte("one"), ResultType: "cart.v1.Receipt"}.Build()

	r := restored{restore(), t}
	r.restart()
	w = r.open()
	if open := openSends(t, w); len(open) != 1 || open[known.name] != 1 {
		t.Fatalf("open sends after the restore: %v", open)
	}
	for _, s := range []*sending{known, lost} {
		w.held(s.name)
		w.resume(s.name)
	}
	d := lost.pull(t, w)
	out, err := w.RecordEffect(t.Context(), v.RecordEffectRequest_builder{Subscriber: lost.name, GrantId: d.GetGrant().GetGrantId(), SourceEpoch: w.Epoch(), Step: step}.Build())
	if err != nil || string(out.GetStepValue()) != "one" {
		t.Fatalf("a step for an event from before the restore: %v, %v", out, err)
	}
	if _, err := w.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: lost.name, GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	known.goOn(t, w, true)
	lost.goOn(t, w, false)
	if open := openSends(t, w); len(open) != 0 {
		t.Errorf("open sends in the end: %v", open)
	}
}
