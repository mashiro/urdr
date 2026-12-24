package celltest

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

func effectRequest(name, id, position, epoch string) *v.RecordEffectRequest {
	s := v.EffectSend_builder{Position: position, ProcessingId: "send", Name: "charge", Destination: "shop", Procedure: "/shop/Pay", Request: []byte("request")}.Build()
	s.SetResend(v.Resend_builder{Source: "remote", Epoch: "one", CommandId: strings.TrimPrefix(cellstate.EffectKey(s), cellstate.EffectPrefix), Operation: "pay", TargetRules: "v1", InputDigest: make([]byte, 32)}.Build())
	return v.RecordEffectRequest_builder{Subscriber: name, GrantId: id, SourceEpoch: epoch, Send: s}.Build()
}

func decided(s *v.EffectSend) *v.Decision {
	fixed := s.GetResend()
	return v.Decision_builder{Source: fixed.GetSource(), Epoch: fixed.GetEpoch(), Operation: fixed.GetOperation(), CommandId: fixed.GetCommandId(), InputDigest: fixed.GetInputDigest(), Outcome: v.Decision_OUTCOME_REJECTED}.Build()
}

func checkEffects(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	const name = "payments"
	p := newParker(t, c, "events", 1)
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "send"}.Build(),
	}}.Build()
	sub, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p.add(p.streams[0], 1)
	delivery, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId()}.Build())
	if err != nil || len(delivery.GetGrant().GetRecords()) != 1 {
		t.Fatalf("pull %v: %v", delivery, err)
	}
	id := delivery.GetGrant().GetGrantId()
	r := effectRequest(name, id, p.at[p.streams[0]][0], c.Epoch())
	refuse := func(r *v.RecordEffectRequest, want connect.Code) {
		t.Helper()
		if _, err := c.RecordEffect(ctx, r); connect.CodeOf(err) != want {
			t.Fatalf("want %v, got %v", want, err)
		}
	}
	wrong := proto.CloneOf(r)
	wrong.GetSend().SetProcessingId("other")
	wrong.GetSend().GetResend().SetCommandId(strings.TrimPrefix(cellstate.EffectKey(wrong.GetSend()), cellstate.EffectPrefix))
	refuse(wrong, connect.CodeFailedPrecondition)
	type reply struct {
		out *v.RecordEffectResponse
		err error
	}
	replies := make(chan reply, 2)
	for range 2 {
		copyReq := proto.CloneOf(r)
		go func() { out, err := c.RecordEffect(ctx, copyReq); replies <- reply{out, err} }()
	}
	wins := 0
	for range 2 {
		got := <-replies
		if got.err != nil || got.out.GetRecord().GetAttempt() != 1 {
			t.Fatalf("claim %v: %v", got.out, got.err)
		}
		if got.out.GetStarted() {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("%d initial sends", wins)
	}
	wrong = proto.CloneOf(r)
	wrong.GetSend().SetDestination("elsewhere")
	refuse(wrong, connect.CodeFailedPrecondition)
	for _, del := range []bool{false, true} {
		change := v.StateChange_builder{Key: cellstate.EffectKey(r.GetSend()), IfVersion: -1, Delete: del, Value: []byte("other")}.Build()
		if del {
			change.SetValue(nil)
		}
		_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{change}}.Build())
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("overwrite (delete %v): %v", del, err)
		}
	}
	r.SetAfter(1)
	out, err := c.RecordEffect(ctx, r)
	if err != nil || !out.GetStarted() || out.GetRecord().GetAttempt() != 2 {
		t.Fatalf("retry %v: %v", out, err)
	}
	r.SetDecision(decided(r.GetSend()))
	refuse(r, connect.CodeAborted)
	r.SetAfter(2)
	for range 2 {
		out, err = c.RecordEffect(ctx, r)
		if err != nil || out.GetStarted() || !proto.Equal(out.GetRecord().GetDecision(), r.GetDecision()) {
			t.Fatalf("rejection %v: %v", out, err)
		}
	}
	_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build())
	if err != nil {
		t.Fatal(err)
	}
	refuse(r, connect.CodeAborted)
}
