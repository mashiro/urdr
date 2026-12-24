package celltest

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// checkAudit follows a Cell that delivers. What an audit of the storage finds is
// for the tests of the adapter.
func checkAudit(t *testing.T, c urdr.Cell) {
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	read := func() *v.AuditStatus {
		t.Helper()
		out, err := c.ReadAudit(t.Context(), &v.ReadAuditRequest{})
		if err != nil {
			t.Fatal(err)
		}
		a := out.GetAudit()
		fresh := a.GetState() == v.AuditStatus_STATE_FRESH
		if a.HasSucceededAt() != fresh || a.HasExpiresAt() != fresh {
			t.Fatal("audit =", a)
		}
		return a
	}
	first := read().GetState()
	if first != v.AuditStatus_STATE_NOT_REQUIRED && first != v.AuditStatus_STATE_PENDING {
		t.Fatal("a new Cell has the audit", first)
	}
	if _, err := c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "audited"}.Build()); err != nil {
		t.Fatal(err)
	}
	a, now := read(), time.Now()
	switch {
	case first == v.AuditStatus_STATE_NOT_REQUIRED && a.GetState() == first:
	case a.GetState() != v.AuditStatus_STATE_FRESH || a.GetSucceededAt().AsTime().After(now.Add(time.Minute)) || !a.GetExpiresAt().AsTime().After(now):
		t.Fatal("a Cell that delivers has the audit", a)
	}
}

// checkOperations reads what runs while a change, switches and omissions begin
// and end.
func checkOperations(t *testing.T, e *viewCell) {
	read := func() *v.ReadOperationsResponse {
		t.Helper()
		out, err := e.ReadOperations(t.Context(), &v.ReadOperationsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	idle := func(when string) {
		t.Helper()
		if out := read(); out.HasChange() || out.HasViewSwitch() || len(out.GetOmissions()) > 0 {
			t.Fatalf("%s there still runs %v", when, out)
		}
	}
	recent := func(at *timestamppb.Timestamp) {
		t.Helper()
		if age := time.Since(at.AsTime()); age < -time.Minute || age > time.Minute {
			t.Fatal("begun at", at.AsTime())
		}
	}
	idle("before the first operation")

	next := orders()
	next.SetCases(next.GetCases()[:1])
	change := e.mustBegin("c1", declare(next))
	out := read()
	if out.GetChange().GetId() != "c1" || out.GetChange().GetNumber() != change.GetNumber() || out.GetChange().GetStage() != v.EmissionOperation_STAGE_CLOSED || out.HasViewSwitch() {
		t.Fatal("during a change there runs", out)
	}
	begun := out.GetChange().GetBegunAt()
	recent(begun)
	e.mustBegin("c1", declare(next))
	if again := read().GetChange().GetBegunAt(); !again.AsTime().Equal(begun.AsTime()) {
		t.Fatal("a repeated call moved the beginning to", again.AsTime())
	}
	e.must(e.abort(change))
	e.must(e.abort(change))
	idle("after the change")
	history(t, e, "c1", "emission_change closing", "emission_change cut", "emission_change aborted")

	e.dependents()
	op := e.mustSwitch("s1", "list@v1", "list@v2", false)
	out = read()
	begun = out.GetViewSwitch().GetBegunAt()
	recent(begun)
	if out.HasChange() || out.GetViewSwitch().GetId() != "s1" || out.GetViewSwitch().GetStage() != v.ViewSwitch_STAGE_CUT {
		t.Fatal("during a switch there runs", out)
	}
	e.must(e.prepare(op))
	if s := read().GetViewSwitch(); s.GetStage() != v.ViewSwitch_STAGE_PREPARED || !s.GetBegunAt().AsTime().Equal(begun.AsTime()) {
		t.Fatal("after the preparation there runs", s)
	}
	e.must(e.prepare(op))
	e.must(e.abortView(op))
	e.must(e.abortView(op))
	idle("after the switch")
	history(t, e, "s1", "view_switch list closing", "view_switch list cut", "view_switch list prepared", "view_switch list aborted")

	e.place(paid)
	grant := e.pull("list@v1").GetGrant()
	pos := grant.GetRecords()[0].GetPosition()
	_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "list@v1", GrantId: grant.GetGrantId()}.Build())
	e.must(err)
	e.work("mail")
	e.work("stock")
	reserve := func(id string) {
		t.Helper()
		_, err := e.ReserveOmission(t.Context(), v.ReserveOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: id, Subscriber: "list@v1", Generation: "one", Position: pos}.Build())
		e.must(err)
	}
	release := func(id string, completed bool) *v.ViewOmission {
		t.Helper()
		out, err := e.ReleaseOmission(t.Context(), v.ReleaseOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: id, Subscriber: "list@v1", Generation: "one", Position: pos, Completed: completed}.Build())
		e.must(err)
		return out.GetOmission()
	}
	reserved := func(ids ...string) {
		t.Helper()
		got := read().GetOmissions()
		if len(got) != len(ids) {
			t.Fatalf("reserved %v, want %v", got, ids)
		}
		for i, id := range ids {
			if got[i].GetOperationId() != id || got[i].GetView() != "list" || got[i].GetStage() != v.ViewOmission_STAGE_RESERVED {
				t.Fatalf("reserved %v, want %v", got, ids)
			}
			recent(got[i].GetBegunAt())
		}
	}
	reserve("o1")
	reserve("o2")
	reserve("o1") // The answer got lost.
	reserved("o1", "o2")
	begun = read().GetOmissions()[0].GetBegunAt()
	if o := release("o1", true); !o.GetBegunAt().AsTime().Equal(begun.AsTime()) {
		t.Fatal("the end of an omission moved its beginning:", o)
	}
	release("o1", true)
	reserve("o1") // It has ended.
	reserved("o2")
	release("o3", false) // It reserved nothing.
	release("o2", false)
	idle("after the omissions")
}
