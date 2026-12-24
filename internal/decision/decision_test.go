package decision_test

import (
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/decision"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func record() *v.Decision {
	return v.Decision_builder{Source: "s", Epoch: "e", StreamType: "account", StreamId: "a", Operation: "op", CommandId: "k",
		InputDigest: []byte("d"), Outcome: v.Decision_OUTCOME_REJECTED, Versions: []uint64{1}}.Build()
}

func details(err error) int {
	ce, _ := errors.AsType[*connect.Error](err)
	n := 0
	for _, d := range ce.Details() {
		if d.Type == "urdr.v1.Decision" {
			n++
		}
	}
	return n
}

func TestOnlyARecordedErrorProvesADecision(t *testing.T) {
	refusal := connect.NewError(connect.CodeAlreadyExists, "taken")
	recorded := decision.Recorded(refusal, record())
	if d, ok := decision.Of(fmt.Errorf("wrapped: %w", recorded)); !ok || !proto.Equal(d, record()) || !decision.Rejected(recorded) || !decision.Final(recorded) {
		t.Errorf("recorded: %v, %v", d, ok)
	}
	if details(recorded) != 1 || details(decision.Recorded(recorded, record())) != 1 {
		t.Error("a recorded error needs its decision once")
	}
	if again := decision.Vetted(recorded); again != error(recorded) {
		t.Errorf("a server changed its own rejection to %v", again)
	}

	// The same error as another process receives it.
	remote := connect.NewError(refusal.Code(), refusal.Message()).WithRemote()
	for _, d := range recorded.Details() {
		remote = remote.WithDetail(d)
	}
	other := record()
	other.SetCommandId("other")
	for name, err := range map[string]error{
		"no error of a command":       refusal,
		"a remote claim":              remote,
		"a rejection of another call": decision.Undecided(recorded),
		"a joined claim":              errors.Join(errors.New("first"), remote),
	} {
		if d, ok := decision.Of(err); ok || decision.Rejected(err) || decision.Final(err) {
			t.Errorf("%s proves %v", name, d)
		}
		sent := decision.Vetted(err)
		if connect.CodeOf(sent) != connect.CodeAlreadyExists || details(sent) != 0 {
			t.Errorf("%s is served as %v with %d decisions", name, sent, details(sent))
		}
	}
	// A record beside a detail that says something else.
	if forged := decision.Vetted(errors.Join(remote, decision.Recorded(refusal, other))); details(forged) != 0 {
		t.Errorf("a server passed on %v", forged)
	}
	if err := decision.Undecided(remote); !errors.Is(err, remote) {
		t.Error("the original error is lost")
	}
	if decision.Undecided(nil) != nil || decision.Vetted(nil) != nil {
		t.Error("no error became one")
	}
	if refused := decision.Refused(refusal); !decision.Final(refused) || decision.Rejected(refused) {
		t.Error("a refused command is final and not rejected")
	}
}

func TestADecisionMatchesItsRequestOnly(t *testing.T) {
	resend := func() *v.Resend {
		return v.Resend_builder{Source: "s", Epoch: "e", Operation: "op", TargetRules: "1", CommandId: "k", InputDigest: []byte("d")}.Build()
	}
	if !decision.Matches(record(), resend()) {
		t.Fatal("the decision of the request does not match")
	}
	for name, change := range map[string]func(*v.Decision){
		"source":    func(d *v.Decision) { d.SetSource("x") },
		"epoch":     func(d *v.Decision) { d.SetEpoch("x") },
		"operation": func(d *v.Decision) { d.SetOperation("x") },
		"command":   func(d *v.Decision) { d.SetCommandId("x") },
		"input":     func(d *v.Decision) { d.SetInputDigest([]byte("x")) },
		"outcome":   func(d *v.Decision) { d.SetOutcome(v.Decision_OUTCOME_UNSPECIFIED) },
	} {
		d := record()
		change(d)
		if decision.Matches(d, resend()) {
			t.Errorf("a decision with another %s matches", name)
		}
	}
	if decision.Matches(nil, resend()) || decision.Matches(record(), nil) || decision.Matches(&v.Decision{}, &v.Resend{}) {
		t.Error("an empty record matches")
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
	if !decision.SetResend(sent, v.Resend_builder{Source: "s"}.Build()) || digest(sent) != digest(plain) || decision.Resend(sent) == nil {
		t.Error("the command id or the resend changed the digest")
	}
	sent.SetAmount(2)
	if digest(sent) == digest(plain) {
		t.Error("another input has the same digest")
	}
}
