package celltest

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
)

// after is a handler that waits for the View "list".
func after(id string, public bool, cases ...string) *v.GroupHandler {
	h := on(id, cases...)
	h.SetWaits([]*v.ViewWait{v.ViewWait_builder{View: "list", Public: public}.Build()})
	return h
}

// lists starts two generations of the View and returns what changes them.
func (e *handoverCell) lists() *viewCell {
	e.t.Helper()
	views := &viewCell{emissionCell: e.emissionCell, contracts: map[string]string{}}
	e.must(views.start("list@v1", generation("one", "placed", "paid"), false))
	e.must(views.start("list@v2", generation("two", "placed", "paid"), false))
	return views
}

func (e *handoverCell) wantDependents(want ...string) {
	e.t.Helper()
	out, err := e.ReadView(e.t.Context(), v.ReadViewRequest_builder{View: "list"}.Build())
	if got := out.GetState().GetDependents(); err != nil || !slices.Equal(got, want) {
		e.t.Fatalf("the dependents are %v %v, want %v", got, err, want)
	}
}

func (e *handoverCell) reserve(id, position string) error {
	_, err := e.ReserveOmission(e.t.Context(), v.ReserveOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: id, Subscriber: "list@v1", Generation: "one", Position: position}.Build())
	return err
}

// checkHandoverWaits splits the handler off that waits for a View. At every
// stage somebody keeps the event that it waits for.
func checkHandoverWaits(t *testing.T, e *handoverCell) {
	views := e.lists()
	one := action(1, on("ship", "paid"), after("mail", true, "placed"))
	left, right := action(2, on("ship", "paid")), action(1, after("mail", true, "placed"))
	split := replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build())
	e.must(e.start("orders", one))
	e.place("a", 0, placed)
	pos := e.fail("orders", one)["a"]
	needed := func(when string) {
		t.Helper()
		e.want("an omission "+when, e.reserve("early", pos), code(connect.CodeFailedPrecondition))
	}

	op := e.mustMove("no", declare(orders()), split)
	e.wantDependents("orders")
	needed("before the freeze")
	e.want("a switch during a handover", second(views.beginSwitch("s1", "list@v1", "list@v2", false)), code(connect.CodeFailedPrecondition))
	e.frozen(op)
	needed("while the group is frozen")
	e.moved(op)
	needed("before the activation")
	e.must(e.abort(op))
	e.wantDependents("orders")

	e.finish(e.mustMove("split", declare(orders()), split))
	e.wantDependents("mails")
	needed("after the split")
	e.must(e.start("orders", left))
	e.must(e.start("mails", right))
	e.wantHandled("orders", left, map[string]string{"a": "1"})
	needed("that only the new group still needs")

	views.work("list@v1")
	views.work("list@v2")
	s := views.mustSwitch("s2", "list@v1", "list@v2", false)
	e.want("a handover during a switch", second(e.beginMove("late", declare(orders()), nil, replace("orders", action(3, on("ship", "paid"))))), code(connect.CodeFailedPrecondition))
	e.want("a switch before the new group is done", views.prepare(s), emission.IsDraining)
	e.wantHandled("mails", right, map[string]string{"a": "1"})
	e.must(views.prepare(s))
	e.must(views.abortView(s))
	e.must(e.reserve("late", pos))
}

// checkHandoverWaitsEnd ends the work that waits for a View. Nothing waits for
// the group any more, whatever it has left.
func checkHandoverWaitsEnd(t *testing.T, e *handoverCell) {
	views := e.lists()
	one, two := action(1, on("ship", "paid"), after("mail", true, "placed")), action(2, on("ship", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, placed)
	pos := e.fail("orders", one)["a"]
	op, err := e.beginMove("end", declare(orders()), []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: "mail", StreamType: "order"}.Build()}, replace("orders", two))
	e.must(err)
	e.want("an omission before the work ends", e.reserve("o1", pos), code(connect.CodeFailedPrecondition))
	e.finish(op)
	e.wantDependents()
	e.must(e.reserve("o1", pos))
	_, err = e.ReleaseOmission(t.Context(), v.ReleaseOmissionRequest_builder{SourceEpoch: e.epoch, OperationId: "o1", Subscriber: "list@v1", Generation: "one", Position: pos}.Build())
	e.must(err)
	s := views.mustSwitch("s1", "list@v1", "list@v2", false)
	views.work("list@v1")
	views.work("list@v2")
	e.must(views.prepare(s))
}

// checkHandoverWaitsAdd makes handlers wait that did not. The former ones can
// have run already, so the condition starts with the events after the change.
func checkHandoverWaitsAdd(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "placed"))
	applied := action(2, on("ship", "paid"), after("mail", false, "placed"))
	e.must(e.start("orders", one))
	refused := func(what string, g *v.GroupContract) {
		t.Helper()
		e.want(what, second(e.beginMove("no", declare(orders()), nil, replace("orders", g))), code(connect.CodeFailedPrecondition))
	}
	refused("a View that has not started", applied)
	e.lists()
	refused("a case that the View does not apply", action(2, on("ship", "paid"), after("mail", false, "placed", "sent")))

	change := func(id string, from, to *v.GroupContract, stream string, drains bool) {
		t.Helper()
		e.place(stream, 0, placed)
		d := e.pull("orders", from)
		op := e.mustMove(id, declare(orders()), replace("orders", to))
		if got := slices.Contains(op.GetDraining(), "orders"); got != drains {
			t.Fatalf("%s waits for the former owner: %v", id, got)
		}
		if err := e.commit(e.order(orders(), id, 0, placed)); emission.IsClosed(err) != drains || !drains && err != nil {
			t.Fatalf("%s: an event of the condition = %v", id, err)
		}
		e.place(id+"-open", 0, paid)
		if drains {
			e.want("a freeze before the last event without the condition", second(e.freeze(op)), emission.IsDraining)
		}
		e.must(e.ack("orders", d))
		e.finish(op)
		e.wantDependents("orders")
		e.must(e.start("orders", to))
		e.handle("orders", to)
	}
	public := action(3, on("ship", "paid"), after("mail", true, "placed"))
	change("apply", one, applied, "a", true)
	change("publish", applied, public, "b", true)
	change("relax", public, action(4, on("ship", "paid"), after("mail", false, "placed")), "c", false)
}

// checkHandoverWaitsView replaces the contract of the generation that an Action
// waits for.
func checkHandoverWaitsView(t *testing.T, e *handoverCell) {
	e.lists()
	e.must(e.start("orders", action(1, after("mail", true, "placed"))))
	less := generation("one", "paid")
	end := v.EndedProcessing_builder{Subscriber: "list@v1", StreamType: "order"}.Build()
	e.want("a View without the events of a dependent", second(e.beginMove("no", declare(orders()), []*v.EndedProcessing{end}, replace("list@v1", less))), code(connect.CodeFailedPrecondition))
	e.finish(e.mustMove("both", declare(orders()), replace("list@v1", generation("one", "placed", "paid", "sent")), replace("orders", action(2, after("mail", true, "placed", "sent")))))
	e.wantDependents("orders")
}
