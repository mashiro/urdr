package celltest

import (
	"slices"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
)

// checkHandoverStatus follows what an operator sees of a split.
func checkHandoverStatus(t *testing.T, e *handoverCell) {
	both, mail, stock := action(1, on("mail", "paid"), on("stock", "paid")), action(2, on("mail", "paid")), action(1, on("stock", "paid"))
	e.must(e.start("orders", both))
	e.must(e.start("other", action(1, on("other", "paid"))))
	see := func(want v.RunningOperation_Stage, frozen ...string) {
		t.Helper()
		ops, err := adminsvc.Operations(t.Context(), e)
		e.must(err)
		if len(ops) != 1 || ops[0].GetKind() != v.RunningOperation_KIND_GROUP_HANDOVER || ops[0].GetStage() != want || !slices.Equal(ops[0].GetGroups(), []string{"orders", "stock"}) {
			t.Fatalf("there runs %v, want %v", ops, want)
		}
		e.still(frozen...)
	}
	next := func() *v.EmissionOperation {
		return e.mustMove("split", declare(orders()), replace("orders", mail, v.NewGroup_builder{Subscriber: "stock", Contract: stock}.Build()))
	}
	op := next()
	see(v.RunningOperation_STAGE_CUT)
	for _, want := range []v.RunningOperation_Stage{v.RunningOperation_STAGE_FREEZING, v.RunningOperation_STAGE_FROZEN} {
		_, err := e.freeze(op)
		e.must(err)
		if want == v.RunningOperation_STAGE_FREEZING {
			see(want, "orders")
		} else {
			see(want, "orders", "stock")
		}
	}
	e.moved(op)
	see(v.RunningOperation_STAGE_MOVED, "orders", "stock")
	e.must(e.activate(op))
	e.must(e.activate(op))
	e.read()
	e.still()
	var want []string
	for _, stage := range []string{"closing", "cut", "freezing", "frozen", "moved", "activated"} {
		want = append(want, "group_handover orders "+stage, "group_handover stock "+stage)
	}
	history(t, e, "split", want...)
	if log, _, err := cellstate.Requests(t.Context(), e, cellstate.RequestFilter{Name: "stock"}); err != nil || len(log) != 6 || log[0].Stage != "activated" {
		t.Fatalf("the history of the new owner: %+v, %v", log, err)
	}
	if ops, err := adminsvc.Operations(t.Context(), e); err != nil || len(ops) != 0 {
		t.Fatal("after the handover there runs", ops, err)
	}
}

// still tells which of the groups a handover keeps from new events.
func (e *handoverCell) still(want ...string) {
	e.t.Helper()
	ps, err := e.SubscriberProgress(e.t.Context(), []string{"orders", "other", "stock"})
	e.must(err)
	var frozen []string
	for _, p := range ps {
		if p.Frozen {
			frozen = append(frozen, p.Name)
		}
	}
	if !slices.Equal(frozen, want) {
		e.t.Fatalf("%q stand still, want %q", frozen, want)
	}
}
