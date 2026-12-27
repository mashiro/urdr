package celltest

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// checkActionSkip skips an event of an Action, which only one without a required
// handler for it allows. The handlers can record nothing for it from then on.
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
	refuse := func(id, processingID string, want connect.Code) {
		t.Helper()
		if _, err := c.RecordEffect(ctx, stepRequest(name, id, position, c.Epoch(), processingID, "charge")); connect.CodeOf(err) != want {
			t.Fatalf("want %v, got %v", want, err)
		}
	}
	refuse(id, "other", connect.CodeFailedPrecondition)
	if _, err := c.RecordEffect(ctx, stepRequest(name, id, position, c.Epoch(), "send", "charge")); err != nil {
		t.Fatal(err)
	}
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
	refuse(id, "send", connect.CodeAborted)
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("an acknowledgement with the grant that the skip ended: %v", err)
	}
	after := pull()
	if !slices.Equal(after.GetSkipped(), []uint32{0}) {
		t.Fatalf("lost skip %v", after)
	}
	id = after.GetGrant().GetGrantId()
	refuse(id, "send", connect.CodeFailedPrecondition)
	if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); err != nil {
		t.Fatal(err)
	}
	if got, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: position}.Build()); err != nil || !got.GetPassed() {
		t.Errorf("the event after the skip: %v, %v", got, err)
	}
}

// checkActionStep races two choices for the same event and processing ID.
// The type and result stay fixed after a lost response or a new grant.
func checkActionStep(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	const name = "price"
	p := newParker(t, c, "events", 1)
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "calculate"}.Build()}}.Build()
	sub, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p.add(p.streams[0], 1)
	pull := func() string {
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId()}.Build())
		if err != nil || d.GetGrant().GetGrantId() == "" {
			t.Fatal(d, err)
		}
		return d.GetGrant().GetGrantId()
	}
	step := v.ActionStep_builder{ProcessingId: "calculate", Name: "price", Position: p.at[p.streams[0]][0], ResultType: "cart.v1.Receipt"}.Build()
	r := v.RecordEffectRequest_builder{Subscriber: name, GrantId: pull(), SourceEpoch: c.Epoch(), Step: step}.Build()
	before, err := c.RecordEffect(ctx, r)
	if err != nil || before.HasStepValue() {
		t.Fatal(before, err)
	}
	type result struct {
		out *v.RecordEffectResponse
		err error
	}
	results := make(chan result, 2)
	for _, price := range []byte{1, 2} {
		attempt := proto.CloneOf(r)
		attempt.GetStep().SetValue([]byte{8, price})
		go func() { out, err := c.RecordEffect(ctx, attempt); results <- result{out, err} }()
	}
	first, other := <-results, <-results
	if first.err != nil || other.err != nil || !proto.Equal(first.out, other.out) || !first.out.HasStepValue() {
		t.Fatal(first, other)
	}
	if _, err := c.ReleaseGrant(ctx, v.ReleaseGrantRequest_builder{Subscriber: name, GrantId: r.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RecordEffect(ctx, r); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("lost grant: %v", err)
	}
	r.SetGrantId(pull())
	step.SetResultType("cart.v1.Different")
	if _, err := c.RecordEffect(ctx, r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("changed result: %v", err)
	}
	step.SetResultType("cart.v1.Receipt")
	retry, err := c.RecordEffect(ctx, r)
	if err != nil || !proto.Equal(retry, first.out) {
		t.Fatal(retry, err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: r.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	step.SetValue([]byte{8, 3})
	if _, err := c.RecordEffect(ctx, r); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("after ack: %v", err)
	}
}
