package decision_test

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/decision"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func TestOnlyARecordedErrorProvesADecision(t *testing.T) {
	refusal := connect.NewError(connect.CodeAlreadyExists, "taken")
	recorded := decision.Recorded(refusal)
	if err := errors.Join(errors.New("first"), recorded); !decision.Rejected(err) || !decision.Final(err) {
		t.Error("the recorded rejection proves nothing")
	}
	for name, err := range map[string]error{
		"no error of a command":       refusal,
		"a rejection of another call": decision.Undecided(recorded),
	} {
		if decision.Rejected(err) || decision.Final(err) || connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Errorf("%s proves a decision", name)
		}
	}
	if err := decision.Undecided(recorded); !errors.Is(err, recorded) {
		t.Error("the original error is lost")
	}
	if decision.Undecided(nil) != nil {
		t.Error("no error became one")
	}
	if refused := decision.Refused(refusal); !decision.Final(refused) || decision.Rejected(refused) {
		t.Error("a refused command is final and not rejected")
	}
}

func TestADigestCoversTheInputAlone(t *testing.T) {
	digest := func(r *testv1.DepositRequest) string {
		t.Helper()
		d, err := decision.Digest(r, (*testv1.DepositRequest).SetCommandId)
		if err != nil {
			t.Fatal(err)
		}
		return string(d)
	}
	plain := testv1.DepositRequest_builder{AccountId: "a", Amount: 1}.Build()
	sent := proto.CloneOf(plain)
	sent.SetCommandId("k")
	if digest(sent) != digest(plain) {
		t.Error("the command id changed the digest")
	}
	sent.SetAmount(2)
	if digest(sent) == digest(plain) {
		t.Error("another input has the same digest")
	}
}
