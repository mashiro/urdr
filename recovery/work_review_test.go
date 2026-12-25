package recovery_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

func TestReconcileWork(t *testing.T) {
	ctx, ledger := context.Background(), recovery.WorkDirectory(t.TempDir())
	id, err := ledger.Identity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	record := func(subscriber string, group *v.GroupContract, attempt uint64, d *v.Decision) recovery.ActionWork {
		return recovery.ActionWork{Group: group, Ledger: id, Source: "shop", Subscriber: subscriber, Contract: subscriber, Key: "key",
			Effect: v.EffectRecord_builder{Attempt: attempt, Decision: d, Send: v.EffectSend_builder{ProcessingId: "pay", Position: store.Position{Source: "shop", Epoch: "one", Key: "a"}.String()}.Build()}.Build()}
	}
	contract := func(id string, handler string) *v.GroupContract {
		return v.GroupContract_builder{WorkLedger: id, Handlers: []*v.GroupHandler{v.GroupHandler_builder{ProcessingId: handler}.Build()}}.Build()
	}
	write := func(w recovery.ActionWork) {
		t.Helper()
		if err := ledger.RecordWork(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	find := func() recovery.ActionWork {
		t.Helper()
		w, err := recovery.FindWork(ctx, ledger, "shop", "key")
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	refused := func(what string, want connect.Code, f recovery.WorkFinding, operator, evidence string) {
		t.Helper()
		if err := recovery.ReconcileWork(ctx, ledger, f, operator, evidence); connect.CodeOf(err) != want {
			t.Errorf("%s: %v, want %v", what, err, want)
		}
	}
	write(record("payments", contract(id, "pay"), 1, nil))
	open := recovery.WorkFinding{Work: find(), Gap: recovery.WorkEventLost}
	refused("no operator", connect.CodeInvalidArgument, open, " ", "case 1")
	refused("no evidence", connect.CodeInvalidArgument, open, "ops", "")
	refused("no gap", connect.CodeInvalidArgument, recovery.WorkFinding{Work: open.Work}, "ops", "case 1")
	refused("an open send that can run again", connect.CodeFailedPrecondition, recovery.WorkFinding{Work: open.Work, Gap: recovery.WorkUnregistered}, "ops", "case 1")
	for range 2 {
		if err := recovery.ReconcileWork(ctx, ledger, open, "ops", "case 1"); err != nil {
			t.Fatal(err)
		}
	}
	refused("another verdict", connect.CodeAlreadyExists, open, "ops", "case 2")

	// The destination answers after the verdict, and the next owner copies it.
	write(record("credits", contract(id, "pay"), 1, &v.Decision{}))
	w := find()
	if w.Subscriber != "payments" || !w.Effect.HasDecision() || w.Verdict != nil {
		t.Errorf("the send lost its first owner: %+v", w)
	}
	refused("an outdated finding", connect.CodeAborted, open, "ops", "case 1")
	if err := recovery.ReconcileWork(ctx, ledger, recovery.WorkFinding{Work: w, Gap: recovery.WorkEventLost}, "ops", "case 3"); err != nil {
		t.Error(err)
	}
	if got := find(); !proto.Equal(got.Effect, w.Effect) {
		t.Errorf("a verdict changed the fact: %+v", got)
	}

	// A backup can contain a valid copy of the decision under the name
	// of the verdict. Retrying the same write must detect the misplaced file.
	const suffix = "-verdict-event-lost-decision"
	names, err := filepath.Glob(filepath.Join(string(ledger), "work-*"+suffix))
	if err != nil || len(names) != 1 {
		t.Fatal(names, err)
	}
	if err := os.Rename(strings.TrimSuffix(names[0], suffix)+"-decision", names[0]); err != nil {
		t.Fatal(err)
	}
	w.Verdict = &recovery.WorkVerdict{Gap: recovery.WorkEventLost, Operator: "ops", Evidence: "case 3"}
	if err := ledger.RecordWork(ctx, w); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Errorf("a decision in place of the verdict: %v", err)
	}

	// An entry of a group without the processing ID is not evidence.
	other := recovery.WorkDirectory(t.TempDir())
	if id, err = other.Identity(ctx); err != nil {
		t.Fatal(err)
	}
	ledger = other
	write(record("payments", contract(id, "pay"), 1, nil))
	write(record("credits", contract(id, "notes"), 1, &v.Decision{}))
	if _, err := recovery.FindWork(ctx, ledger, "shop", "key"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Errorf("a copy by a group without the handler: %v", err)
	}
}

// A decision stands without the starts from before its Action had a ledger. An
// open history does not, and a gap after a recorded start is damage.
func TestWorkHistory(t *testing.T) {
	ctx := t.Context()
	send := v.EffectSend_builder{ProcessingId: "pay", Position: store.Position{Source: "shop", Epoch: "one", Key: "a"}.String()}.Build()
	for name, tc := range map[string]struct {
		starts   []uint64
		decision uint64
		want     connect.Code
	}{
		"every start":              {starts: []uint64{1, 2}, decision: 2},
		"last start not copied":    {starts: []uint64{1}, decision: 2},
		"decided before recording": {decision: 3},
		"two starts missing":       {starts: []uint64{1}, decision: 3, want: connect.CodeDataLoss},
		"first start missing":      {starts: []uint64{2}, want: connect.CodeDataLoss},
		"open with a gap":          {starts: []uint64{1, 3}, want: connect.CodeDataLoss},
	} {
		ledger := recovery.WorkDirectory(t.TempDir())
		id, err := ledger.Identity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		write := func(attempt uint64, d *v.Decision) {
			group := v.GroupContract_builder{WorkLedger: id, Handlers: []*v.GroupHandler{v.GroupHandler_builder{ProcessingId: "pay"}.Build()}}.Build()
			if err := ledger.RecordWork(ctx, recovery.ActionWork{Group: group, Ledger: id, Source: "shop", Subscriber: "payments", Contract: "one", Key: "key",
				Effect: v.EffectRecord_builder{Send: send, Attempt: attempt, Decision: d}.Build()}); err != nil {
				t.Fatal(err)
			}
		}
		for _, n := range tc.starts {
			write(n, nil)
		}
		if tc.decision > 0 {
			write(tc.decision, &v.Decision{})
		}
		w, err := recovery.FindWork(ctx, ledger, "shop", "key")
		if tc.want == 0 && (err != nil || w.Effect.GetAttempt() != tc.decision) || tc.want != 0 && connect.CodeOf(err) != tc.want {
			t.Errorf("%s: %v, %v", name, w.Effect, err)
		}
	}
}
