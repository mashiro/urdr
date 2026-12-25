package cellatomic

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestProofIdentity(t *testing.T) {
	r := v.LookupDecisionRequest_builder{Epoch: "old", Prepared: true, ReconcileErased: true, Command: "transfer", CommandId: "id", Payload: []byte("coins"), DecideBefore: timestamppb.New(time.Unix(90, 2))}.Build()
	a, b := store.StreamRef{Type: "wallet", ID: "a"}, store.StreamRef{Type: "wallet", ID: "b"}
	refs := []store.StreamRef{a, b}
	raw := Proof(ProofKey(r, r.GetEpoch(), refs), []uint64{0, 2}, true)
	if !ErasedProof(ConfirmErased(r, refs, raw)).GetRejected() {
		t.Fatal("missing rejection")
	}
	check := func(q *v.LookupDecisionRequest, targets []store.StreamRef, data []byte) {
		t.Helper()
		if err := ConfirmErased(q, targets, data); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatalf("adopted damaged or misplaced proof: %v", err)
		}
	}
	for _, change := range []func(*v.LookupDecisionRequest){
		func(q *v.LookupDecisionRequest) { q.SetCommand("deposit") },
		func(q *v.LookupDecisionRequest) { q.SetCommandId("other") },
		func(q *v.LookupDecisionRequest) { q.SetEphemeralOutcome(true) },
		func(q *v.LookupDecisionRequest) { q.SetEpoch("new") },
		func(q *v.LookupDecisionRequest) { q.SetPayload([]byte("gold")) },
		func(q *v.LookupDecisionRequest) { q.SetDecideBefore(timestamppb.New(time.Unix(90, 3))) },
	} {
		q := proto.CloneOf(r)
		change(q)
		check(q, refs, raw)
	}
	check(r, []store.StreamRef{b, a}, raw)
	check(r, refs[:1], raw)
	for i := range raw {
		bad := slices.Clone(raw)
		bad[i] ^= 1
		check(r, refs, bad)
		check(r, refs, raw[:i])
	}
}
