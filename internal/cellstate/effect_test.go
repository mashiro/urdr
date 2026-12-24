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
		// The list has the effect from its first attempt to its decision.
		if open := len(next) == 2 && next[1].Next != nil; attempt == 1 && won != open || r.HasDecision() && next != nil && (len(next) != 2 || next[1].Next != nil) {
			t.Fatalf("wrote %v to the list of open effects", next)
		}
		if next != nil {
			current = next[0].Next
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
	r.GetSend().SetRequest([]byte("other"))
	step(connect.CodeFailedPrecondition, false, 0)
	if !proto.Equal(saved, current) {
		t.Fatal("overwrote a decision")
	}
}

func TestEffectVersionIsEvidence(t *testing.T) {
	r := v.RecordEffectRequest_builder{SourceEpoch: "one", Send: v.EffectSend_builder{Position: store.Position{Source: "shop", Epoch: "one", Key: "1"}.String(), ProcessingId: "send", Name: "charge"}.Build()}.Build()
	_, writes, err := RecordEffect(nil, r)
	if err != nil {
		t.Fatal(err)
	}
	e := writes[0].Next
	for _, version := range []uint64{0, 2, 3} {
		e.SetVersion(version)
		if _, err := ReadEffect(e); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("version %d: %v", version, err)
		}
	}
}

func TestNoNewAttemptFromABackup(t *testing.T) {
	pos := store.Position{Source: "shop", Epoch: "old", Key: "1"}.String()
	r := v.RecordEffectRequest_builder{SourceEpoch: "old", Send: v.EffectSend_builder{Position: pos, ProcessingId: "send", Name: "charge"}.Build()}.Build()
	_, saved, err := RecordEffect(nil, r)
	if err != nil {
		t.Fatal(err)
	}
	r.SetSourceEpoch("new")
	if _, _, err := RecordEffect(nil, r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("lost attempt: %v", err)
	}
	if got, _, err := RecordEffect(saved[0].Next, r); err != nil || got.GetStarted() {
		t.Errorf("existing attempt: %v %v", got, err)
	}
	r.SetAfter(1)
	if _, _, err := RecordEffect(saved[0].Next, r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("restarted attempt: %v", err)
	}
}
