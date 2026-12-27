package celltest

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// checkActionSkip skips an event of an Action, which only one without a required
// handler for it allows. The skip ends the grant that has the event.
func checkActionSkip(t *testing.T, c urdr.Cell, required bool) {
	ctx := t.Context()
	const name = "payments"
	p := newParker(t, c, "events", 1)
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "send", OptionalProcessing: true}.Build(),
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"removed"}, ProcessingId: "required"}.Build(),
	}}.Build()
	if required {
		group.GetHandlers()[1].SetCases([]string{"added"})
	}
	sub, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p.add(p.streams[0], 1)
	pull := func() *v.PullDeliveryResponse {
		t.Helper()
		for {
			d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId(), MaxParked: 16}.Build())
			if err != nil {
				t.Fatal(err)
			}
			if len(d.GetGrant().GetRecords()) == 1 {
				return d
			}
			// A failed event comes again after its backoff.
			select {
			case <-ctx.Done():
				t.Fatal("the event did not come")
			case <-time.After(time.Millisecond):
			}
		}
	}
	position := p.at[p.streams[0]][0]
	id := pull().GetGrant().GetGrantId()
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id, Blocked: p.fails(p.streams[0], 1), MaxBackoffMillis: 1}.Build()); err != nil {
		t.Fatal(err)
	}
	id = pull().GetGrant().GetGrantId()
	skip := v.SkipFailureRequest_builder{Subscriber: name, Position: position, Actor: "operator"}.Build()
	_, err = c.SkipFailure(ctx, skip)
	if required {
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("skipped required processing: %v", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("an acknowledgement with the grant that the skip ended: %v", err)
	}
	after := pull()
	if !slices.Equal(after.GetSkipped(), []uint32{0}) {
		t.Fatalf("lost skip %v", after)
	}
	id = after.GetGrant().GetGrantId()
	if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); err != nil {
		t.Fatal(err)
	}
	if got, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: position}.Build()); err != nil || !got.GetPassed() {
		t.Errorf("the event after the skip: %v, %v", got, err)
	}
}
