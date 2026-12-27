package cellstate

import (
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestEffectAttempt(t *testing.T) {
	r := v.RecordEffectRequest_builder{Subscriber: "mail", GrantId: "grant", SourceEpoch: "one", Send: v.EffectSend_builder{Position: store.Position{Source: "shop", Epoch: "one", Key: "1"}.String(), ProcessingId: "send", Name: "charge", Destination: "shop", Procedure: "/shop/Pay", Request: []byte("request"), Resend: v.Resend_builder{Source: "source", Epoch: "one", CommandId: "k", Operation: "pay"}.Build()}.Build()}.Build()
	var current *v.StateEntry
	step := func(want connect.Code, won bool, attempt uint64) {
		t.Helper()
		out, next, err := RecordEffect(current, r)
		if err != nil {
			if want == 0 || connect.CodeOf(err) != want || next != nil {
				t.Fatalf("got %v, want %v", err, want)
			}
			return
		}
		if want != 0 || out.GetStarted() != won || out.GetRecord().GetAttempt() != attempt {
			t.Fatalf("got %v, want %v %v %d", out, want, won, attempt)
		}
		if next != nil {
			current = next
		}
	}
	step(0, true, 1)
	step(0, false, 1)
	r.SetAfter(1)
	step(0, true, 2)
	step(0, false, 2)
	r.SetDecision(v.Decision_builder{Source: "source", Epoch: "one", CommandId: "k", Operation: "pay", Outcome: v.Decision_OUTCOME_ACCEPTED}.Build())
	step(connect.CodeAborted, false, 0)
	r.SetAfter(2)
	step(0, false, 2)
	saved := proto.CloneOf(current)
	step(0, false, 2)
	r.GetDecision().SetOutcome(v.Decision_OUTCOME_REJECTED)
	step(connect.CodeFailedPrecondition, false, 0)
	r.ClearDecision()
	step(0, false, 2)
	// The decision has the digest of the request and not the request itself.
	r.GetSend().GetResend().SetInputDigest([]byte("other"))
	step(connect.CodeFailedPrecondition, false, 0)
	if !proto.Equal(saved, current) {
		t.Fatal("overwrote a decision")
	}
}

func TestEffectVersionIsEvidence(t *testing.T) {
	r := v.RecordEffectRequest_builder{SourceEpoch: "one", Send: v.EffectSend_builder{Position: store.Position{Source: "shop", Epoch: "one", Key: "1"}.String(), ProcessingId: "send", Name: "charge", Request: []byte("request")}.Build()}.Build()
	_, e, err := RecordEffect(nil, r)
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []uint64{0, 2, 3} {
		e.SetVersion(version)
		if _, err := ReadEffect(e); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("version %d: %v", version, err)
		}
	}
}

// An operator has resumed the Action after a restore. The backup can have the
// record of the event's work or not.
func TestAnEventFromBeforeARestoreGoesOn(t *testing.T) {
	pos := store.Position{Source: "shop", Epoch: "old", Key: "1"}.String()
	send := v.RecordEffectRequest_builder{SourceEpoch: "old", Send: v.EffectSend_builder{Position: pos, ProcessingId: "send", Name: "charge", Request: []byte("request")}.Build()}.Build()
	_, saved, err := RecordEffect(nil, send)
	if err != nil {
		t.Fatal(err)
	}
	send.SetSourceEpoch("new")
	if got, _, err := RecordEffect(nil, send); err != nil || !got.GetStarted() || got.GetRecord().GetAttempt() != 1 {
		t.Errorf("a send whose record was lost: %v, %v", got, err)
	}
	if got, _, err := RecordEffect(saved, send); err != nil || got.GetStarted() {
		t.Errorf("an attempt from before: %v, %v", got, err)
	}
	send.SetAfter(1)
	if got, _, err := RecordEffect(saved, send); err != nil || !got.GetStarted() || got.GetRecord().GetAttempt() != 2 {
		t.Errorf("the next attempt: %v, %v", got, err)
	}
	step := v.RecordEffectRequest_builder{SourceEpoch: "new", Step: v.ActionStep_builder{Position: pos, ProcessingId: "send", Name: "choose"}.Build()}.Build()
	if got, _, err := RecordEffect(nil, step); err != nil || got.HasStepValue() {
		t.Errorf("a step without a record: %v, %v", got, err)
	}
	step.GetStep().SetValue([]byte("one"))
	if got, next, err := RecordEffect(nil, step); err != nil || next == nil || string(got.GetStepValue()) != "one" {
		t.Errorf("the result of the step: %v, %v", got, err)
	}
}
