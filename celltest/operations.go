package celltest

import (
	"testing"
	"time"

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

// checkOperations reads what runs while a change begins and ends.
func checkOperations(t *testing.T, c urdr.Cell) {
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	e := &emissionCell{Cell: c, t: t}
	e.read()
	e.extend(declare(orders()))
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
		if out := read(); out.HasChange() {
			t.Fatalf("%s there still runs %v", when, out)
		}
	}
	idle("before the first operation")

	next := orders()
	next.SetCases(next.GetCases()[:1])
	change := e.mustBegin("c1", declare(next))
	out := read()
	if out.GetChange().GetId() != "c1" || out.GetChange().GetNumber() != change.GetNumber() || out.GetChange().GetStage() != v.EmissionOperation_STAGE_CLOSED {
		t.Fatal("during a change there runs", out)
	}
	begun := out.GetChange().GetBegunAt()
	if age := time.Since(begun.AsTime()); age < -time.Minute || age > time.Minute {
		t.Fatal("begun at", begun.AsTime())
	}
	e.mustBegin("c1", declare(next))
	if again := read().GetChange().GetBegunAt(); !again.AsTime().Equal(begun.AsTime()) {
		t.Fatal("a repeated call moved the beginning to", again.AsTime())
	}
	e.must(e.abort(change))
	e.must(e.abort(change))
	idle("after the change")
	history(t, e, "c1", "emission_change closing", "emission_change cut", "emission_change aborted")
}
