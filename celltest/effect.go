package celltest

import (
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

func effectRequest(name, id, position, epoch string) *v.RecordEffectRequest {
	return effectRequestOf(name, id, position, epoch, "send")
}

func effectRequestOf(name, id, position, epoch, processingID string) *v.RecordEffectRequest {
	s := v.EffectSend_builder{Position: position, ProcessingId: processingID, Name: "charge", Destination: "shop", Procedure: "/shop/Pay", Request: []byte("request")}.Build()
	s.SetResend(v.Resend_builder{Source: "remote", Epoch: "one", CommandId: strings.TrimPrefix(cellstate.EffectKey(s), cellstate.EffectPrefix), Operation: "pay", TargetRules: "v1", InputDigest: make([]byte, 32)}.Build())
	return v.RecordEffectRequest_builder{Subscriber: name, GrantId: id, SourceEpoch: epoch, Send: s}.Build()
}

func decided(s *v.EffectSend) *v.Decision {
	fixed := s.GetResend()
	return v.Decision_builder{Source: fixed.GetSource(), Epoch: fixed.GetEpoch(), Operation: fixed.GetOperation(), CommandId: fixed.GetCommandId(), InputDigest: fixed.GetInputDigest(), Outcome: v.Decision_OUTCOME_REJECTED}.Build()
}

// recordOf reads what the Cell keeps of a send, or nil.
func recordOf(t *testing.T, c urdr.Cell, s *v.EffectSend) *v.EffectRecord {
	t.Helper()
	j, err := c.ShardOf(s.GetPosition())
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.GetState(t.Context(), v.GetStateRequest_builder{Shard: int32(j), Keys: []string{cellstate.EffectKey(s)}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	record, err := cellstate.ReadEffect(out.GetEntries()[0])
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// withoutRequest is what the Cell keeps of a send with a decision. The digest in
// its Resend still tells which request it was.
func withoutRequest(s *v.EffectSend) *v.EffectSend {
	s = proto.CloneOf(s)
	s.SetRequest(nil)
	return s
}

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
	delivery, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId()}.Build())
	if err != nil || len(delivery.GetGrant().GetRecords()) != 1 || len(delivery.GetUndecided()) != 0 {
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
	wrong = proto.CloneOf(r)
	wrong.SetSend(withoutRequest(r.GetSend()))
	refuse(wrong, connect.CodeInvalidArgument)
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
	first := outstanding(t, c, name)
	if first.UnknownSends != 1 || time.Since(first.UnknownSince).Abs() > time.Minute {
		t.Fatalf("a send without a decision: %+v", first)
	}
	for _, pos := range []string{"", r.GetSend().GetPosition()} {
		_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id, ThroughPosition: pos}.Build())
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("ack through an undecided effect: %v", err)
		}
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
	// A caller may still park the event. A fresh grant to catch it up
	// cannot clear the park or pass it without resolving the send.
	_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id,
		Park: []*v.ParkedEvent{p.fails(p.streams[0], 1)}, MaxBackoffMillis: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: p.streams[0], IgnoredSubscribers: []string{name, p.sub}}.Build())
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("delete with undecided send: %v", err)
	}
	id = ""
	for deadline := time.Now().Add(10 * time.Second); id == "" && time.Now().Before(deadline); {
		retry, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId(), MaxParked: 16}.Build())
		if err != nil {
			t.Fatal(err)
		}
		id = retry.GetGrant().GetGrantId()
		if id != "" && !slices.Equal(retry.GetUndecided(), []uint32{0}) {
			t.Fatalf("the grant names the undecided events %v, want the first", retry.GetUndecided())
		}
	}
	if id == "" {
		t.Fatal("no catch-up grant")
	}
	r.SetGrantId(id)
	skip := v.SkipFailureRequest_builder{Subscriber: name, Position: r.GetSend().GetPosition(), Actor: "operator"}.Build()
	if required {
		if _, err := c.SkipFailure(ctx, skip); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("skipped required processing with a pending send: %v", err)
		}
	}
	_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build())
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("catch-up with undecided send: %v", err)
	}
	r.SetAfter(1)
	out, err := c.RecordEffect(ctx, r)
	if err != nil || !out.GetStarted() || out.GetRecord().GetAttempt() != 2 {
		t.Fatalf("retry %v: %v", out, err)
	}
	if kept := recordOf(t, c, r.GetSend()); !proto.Equal(kept.GetSend(), r.GetSend()) {
		t.Fatalf("a send without a decision is kept as %v", kept)
	}
	if o := outstanding(t, c, name); o.UnknownSends != 1 || !o.UnknownSince.Equal(first.UnknownSince) {
		t.Fatalf("another attempt of one send: %+v, before %+v", o, first)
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
	// The request is not needed any more. Whoever has it can still ask with it.
	kept := recordOf(t, c, r.GetSend())
	if !proto.Equal(kept.GetSend(), withoutRequest(r.GetSend())) || !proto.Equal(kept, out.GetRecord()) {
		t.Fatalf("a send with a decision is kept as %v", kept)
	}
	again := proto.CloneOf(r)
	again.SetSend(kept.GetSend())
	again.SetAfter(0)
	again.ClearDecision()
	if out, err := c.RecordEffect(ctx, again); err != nil || out.GetStarted() || !proto.Equal(out.GetRecord(), kept) {
		t.Fatalf("the decision without the request: %v, %v", out, err)
	}
	again.GetSend().SetDestination("elsewhere")
	refuse(again, connect.CodeFailedPrecondition)
	if o := outstanding(t, c, name); o.UnknownSends != 0 {
		t.Fatalf("a decided send: %+v", o)
	}
	if required {
		if _, err := c.SkipFailure(ctx, skip); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("skipped required processing: %v", err)
		}
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); err != nil {
			t.Fatal(err)
		}
		refuse(r, connect.CodeAborted)
		return
	}
	if _, err := c.SkipFailure(ctx, skip); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("ack with a revoked grant: %v", err)
	}
	refuse(r, connect.CodeAborted)
	after, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId(), MaxParked: 16}.Build())
	if err != nil || len(after.GetSkipped()) != 1 || after.GetSkipped()[0] != 0 || len(after.GetUndecided()) != 0 {
		t.Fatalf("lost skip %v: %v", after, err)
	}
	late := effectRequest(name, after.GetGrant().GetGrantId(), skip.GetPosition(), c.Epoch())
	late.GetSend().SetName("other")
	late.GetSend().GetResend().SetCommandId(strings.TrimPrefix(cellstate.EffectKey(late.GetSend()), cellstate.EffectPrefix))
	refuse(late, connect.CodeFailedPrecondition)
	_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: after.GetGrant().GetGrantId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
}

// checkSkippedSend skips an event whose send has no decision. The send goes with
// it, and nothing holds the event back. That of another Action stays.
func checkSkippedSend(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	p := newParker(t, c, "events", 1)
	at := p.streams[0]
	payments, points := startSending(t, c, "payments", "pay"), startSending(t, c, "points", "earn")
	p.add(at, 1)
	position := p.at[at][0]
	for _, s := range []*sending{payments, points} {
		s.begin(t, c, position)
	}
	again := effectRequestOf(payments.name, payments.grant, position, c.Epoch(), payments.processingID)
	again.GetSend().SetName("again")
	again.GetSend().GetResend().SetCommandId(strings.TrimPrefix(cellstate.EffectKey(again.GetSend()), cellstate.EffectPrefix))
	if out, err := c.RecordEffect(ctx, again); err != nil || !out.GetStarted() {
		t.Fatalf("a second send: %v, %v", out, err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: payments.name, GrantId: payments.grant,
		Park: []*v.ParkedEvent{p.fails(at, 1)}, MaxRetries: new(uint32(0))}.Build()); err != nil {
		t.Fatal(err)
	}
	if o := outstanding(t, c, payments.name); o.UnknownSends != 2 {
		t.Fatalf("before the skip: %+v", o)
	}
	if _, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: payments.name, Position: position, Actor: "operator"}.Build()); err != nil {
		t.Fatalf("skip with a pending send: %v", err)
	}
	if o := outstanding(t, c, payments.name); o.UnknownSends != 0 {
		t.Errorf("after the skip: %+v", o)
	}
	if open := openSends(t, c); len(open) != 1 || open[points.name] != 1 {
		t.Errorf("open sends after the skip: %v, want the one of the other Action", open)
	}
	for _, send := range []*v.EffectSend{payments.send, again.GetSend()} {
		if left := recordOf(t, c, send); left != nil {
			t.Errorf("the Cell keeps a request that nobody sends again: %v", left)
		}
	}
	if recordOf(t, c, points.send) == nil {
		t.Error("the skip took the request of the other Action")
	}
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: payments.name, ContractId: payments.contract, MaxParked: 16}.Build())
	if err != nil || !slices.Equal(d.GetSkipped(), []uint32{0}) || len(d.GetUndecided()) != 0 {
		t.Fatalf("the skipped event: %v, %v", d, err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: payments.name, GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if got, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: payments.name, Position: position}.Build()); err != nil || !got.GetPassed() {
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
