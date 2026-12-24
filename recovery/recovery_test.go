package recovery_test

import (
	"maps"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/recovery"
)

func TestApprovalNeedsEveryAnswer(t *testing.T) {
	report := &recovery.Report{Source: "shop", Epoch: "new", Previous: "old", Events: 3, Questions: recovery.Questions()}
	evidence := map[recovery.Question]string{}
	for _, q := range report.Questions {
		evidence[q] = "ticket 7"
	}
	full := recovery.Approval{Epoch: "new", Digest: report.Digest(), Operator: "on call", Evidence: evidence}
	if err := full.Check(report); err != nil {
		t.Fatal(err)
	}
	refused := func(name string, a recovery.Approval, r *recovery.Report) {
		t.Helper()
		if err := a.Check(r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: %v", name, err)
		}
	}
	refused("nothing", recovery.Approval{}, report)
	for _, q := range report.Questions {
		a := full
		a.Evidence = maps.Clone(evidence)
		a.Evidence[q] = " "
		refused("no answer about "+string(q), a, report)
	}
	a := full
	a.Evidence = maps.Clone(evidence)
	a.Evidence["weather"] = "sunny"
	refused("an answer to no question", a, report)
	a = full
	a.Operator = ""
	refused("no operator", a, report)
	changed := *report
	changed.Events++
	refused("another report", full, &changed)
	changed.Epoch = "newer"
	a = full
	a.Digest = changed.Digest()
	refused("another epoch", a, &changed)
	broken := *report
	broken.Problems = []recovery.Problem{{Check: "log", Detail: "a gap"}}
	a = full
	a.Digest = broken.Digest()
	refused("a problem", a, &broken)
}
