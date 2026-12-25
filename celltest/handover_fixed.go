package celltest

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// sends is a handler that sends without a record, as effectRequest does.
func sends(cases ...string) *v.GroupHandler {
	h := on("send", cases...)
	h.SetFixedSends([]*v.FixedDestination{
		v.FixedDestination_builder{Name: "shop", Procedure: "/shop/Pay", Source: "remote", Epoch: "one", Operation: "pay", TargetRules: "v1"}.Build(),
	})
	return h
}

func unsettled(err error) bool { return refused(err) && strings.Contains(err.Error(), "not settled") }

// settle records the send of an event with the authority that the caller sets.
func (e *handoverCell) settle(name, position string, by func(*v.RecordFixedSendsRequest)) error {
	send := effectRequest(name, "", position, e.epoch).GetSend()
	r := v.RecordFixedSendsRequest_builder{Subscriber: name, SourceEpoch: e.epoch, Position: position, ProcessingId: "send", Complete: true,
		Sends: []*v.FixedSend{v.FixedSend_builder{Send: send, Decision: decided(send)}.Build()}}.Build()
	by(r)
	_, err := e.RecordFixedSends(e.t.Context(), r)
	return err
}

func (e *handoverCell) pause(name string) {
	e.t.Helper()
	_, err := e.PauseSubscriber(e.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build())
	e.must(err)
}

// operate settles an event of a paused group.
func (e *handoverCell) operate(name string, g *v.GroupContract, position string) error {
	e.t.Helper()
	state, err := e.GetState(e.t.Context(), v.GetStateRequest_builder{Subscriber: name}.Build())
	e.must(err)
	return e.settle(name, position, func(r *v.RecordFixedSendsRequest) {
		r.SetOperator(v.RecordFixedSendsRequest_Operator_builder{ContractId: cellstate.ContractID(g), Generation: state.GetGeneration(), Actor: "alice"}.Build())
	})
}

func (e *handoverCell) giveBack(name string, d *v.PullDeliveryResponse) {
	e.t.Helper()
	_, err := e.ReleaseGrant(e.t.Context(), v.ReleaseGrantRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId()}.Build())
	e.must(err)
}

func (e *handoverCell) erase(id string, ignored ...string) error {
	_, err := e.DeleteStream(e.t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: id, IgnoredSubscribers: ignored}.Build())
	return err
}

func (e *handoverCell) wantDelivered(name, stream, after, end string) {
	e.t.Helper()
	shard := store.Shard(store.StreamRef{Type: "order", ID: stream}, e.Shards())
	d, err := e.ReadDelivered(e.t.Context(), v.ReadDeliveredRequest_builder{Subscriber: name, Shard: int32(shard)}.Build())
	e.must(err)
	if d.GetAfterPosition() != after || d.GetEndPosition() != end {
		e.t.Fatalf("%s was delivered (%q, %q], want (%q, %q]", name, d.GetAfterPosition(), d.GetEndPosition(), after, end)
	}
}

// checkHandoverFixed gives a handler with fixed sends to another owner while
// their outcome is unknown. A former worker can still send them, so the new
// owner has to know how far it was delivered and what is parked and settled.
func checkHandoverFixed(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), sends("paid"))
	left, right := action(2, on("ship", "paid")), action(1, sends("paid"))
	e.must(e.start("orders", one))
	e.place("bad", 0, paid)
	d := e.pull("orders", one)
	bad := d.GetGrant().GetRecords()[0].GetPosition()
	_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "orders", GrantId: d.GetGrant().GetGrantId(),
		Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: bad, Error: "no"}.Build()}, MaxBackoffMillis: 3600_000}.Build())
	e.must(err)
	// The other stream has the same shard, so that its lane has all there is.
	const stream = "bad2"
	e.place(stream, 0, paid, paid)
	for d = e.next("orders", one); d.GetGrant().GetRecords()[0].GetStreamId() != stream; d = e.next("orders", one) {
		e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: bad, Error: "no"}.Build()))
	}
	first, last := d.GetGrant().GetRecords()[0].GetPosition(), d.GetGrant().GetRecords()[1].GetPosition()
	e.must(e.settle("orders", first, func(r *v.RecordFixedSendsRequest) { r.SetGrantId(d.GetGrant().GetGrantId()) }))
	e.giveBack("orders", d)
	e.place(stream, 2, paid) // Never delivered.
	shard := func(id string) int { return store.Shard(store.StreamRef{Type: "order", ID: id}, e.Shards()) }
	after := ""
	if shard("bad") == shard(stream) {
		after = bad
	}
	e.wantDelivered("orders", stream, after, last)

	for what, change := range map[string]func(*v.GroupHandler){
		"another destination": func(h *v.GroupHandler) { h.GetFixedSends()[0].SetEpoch("two") },
		"no destination":      func(h *v.GroupHandler) { h.SetFixedSends(nil) },
	} {
		other := proto.CloneOf(right)
		change(other.GetHandlers()[0])
		_, err := e.beginMove("other", declare(orders()), nil, replace("orders", left, v.NewGroup_builder{Subscriber: "payer", Contract: other}.Build()))
		e.want(what, err, func(err error) bool { return refused(err) && strings.Contains(err.Error(), "fixed sends") })
	}

	split := replace("orders", left, v.NewGroup_builder{Subscriber: "payer", Contract: right}.Build())
	op := e.mustMove("aborted", declare(orders()), split)
	e.frozen(op)
	e.moved(op)
	e.want("a deletion during the handover", e.erase(stream, "orders", "payer"), unsettled)
	e.must(e.abort(op))
	e.read()
	e.wantDelivered("orders", stream, after, last)
	e.want("a deletion after an abort", e.erase(stream, "orders"), unsettled)

	e.finish(e.mustMove("split", declare(orders()), split))
	e.must(e.start("orders", left))
	e.must(e.start("payer", right))
	e.wantDelivered("payer", stream, after, last)
	e.want("a deletion after the split", e.erase(stream, "orders", "payer"), unsettled)
	e.want("a deletion of a parked stream after the split", e.erase("bad", "orders", "payer"), unsettled)
	e.pause("orders")
	e.want("a send that the former owner settles", e.operate("orders", left, last), refused)

	// The same group under another contract.
	later := action(2, sends("paid"), on("mail", "placed"))
	e.finish(e.mustMove("replace", declare(orders()), replace("payer", later)))
	e.must(e.start("payer", later))
	e.wantDelivered("payer", stream, after, last)
	e.want("a deletion after the replacement", e.erase(stream, "orders", "payer"), unsettled)
	e.pause("payer")
	e.must(e.operate("payer", later, last))
	e.must(e.erase(stream, "orders", "payer")) // The former owner has settled the first event.
	e.must(e.operate("payer", later, bad))
	e.must(e.erase("bad", "orders", "payer"))
}

// checkHandoverFixedEnd ends a handler with fixed sends, or takes one of its
// cases away. Its former owner first passes every event that it was given.
func checkHandoverFixedEnd(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), sends("placed", "paid"))
	fewer := action(2, on("ship", "paid"), sends("placed"))
	none := action(3, on("ship", "paid"))
	ended := []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: "send", StreamType: "order"}.Build()}
	e.must(e.start("orders", one))
	now := one
	for _, step := range []struct {
		stream string
		event  int32
		next   *v.GroupContract
	}{{"a", paid, fewer}, {"b", placed, none}} {
		e.place(step.stream, 0, step.event)
		e.giveBack("orders", e.pull("orders", now)) // Its worker can have sent.
		op, err := e.beginMove("end-"+step.stream, declare(orders()), ended, replace("orders", step.next))
		e.must(err)
		e.want("an event that the change takes from its handler", e.commit(e.order(orders(), step.stream+"-later", 0, step.event)), emission.IsClosed)
		_, err = e.freeze(op)
		e.want("a freeze beside unsettled sends", err, emission.IsDraining)
		e.want("a deletion of unsettled sends", e.erase(step.stream, "orders"), unsettled)
		e.wantHandled("orders", now, map[string]string{step.stream: "1"})
		e.finish(op)
		now = step.next
		e.must(e.start("orders", now))
		e.place(step.stream+"-later", 0, paid)
		e.wantHandled("orders", now, map[string]string{step.stream + "-later": "1"})
	}
}
