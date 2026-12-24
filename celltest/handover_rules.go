package celltest

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// may is a handler that may decline an event.
func may(id string, cases ...string) *v.GroupHandler {
	h := on(id, cases...)
	h.SetOptionalProcessing(true)
	return h
}

// with is a handler that changes the timers of another one.
func with(id, owner string, cases ...string) *v.GroupHandler {
	h := on(id, cases...)
	h.SetTimerOwner(owner)
	return h
}

// fail parks the first event of every stream that the group has not read, and
// returns their positions by stream.
func (e *handoverCell) fail(name string, g *v.GroupContract) map[string]string {
	e.t.Helper()
	failed := map[string]string{}
	for d := e.pull(name, g); d != nil; d = e.pull(name, g) {
		var park []*v.ParkedEvent
		for _, rec := range d.GetGrant().GetRecords() {
			if failed[rec.GetStreamId()] == "" {
				failed[rec.GetStreamId()] = rec.GetPosition()
				park = append(park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "no"}.Build())
			}
		}
		// Only a new generation retries them.
		_, err := e.Ack(e.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), Park: park, MaxRetries: new(uint32(0))}.Build())
		e.must(err)
	}
	return failed
}

func (e *handoverCell) skip(name, position string) error {
	_, err := e.SkipFailure(e.t.Context(), v.SkipFailureRequest_builder{Subscriber: name, Position: position, Actor: "operator"}.Build())
	return err
}

// left handles all events of a group and returns the streams with a skipped
// and with a handled event.
func (e *handoverCell) left(name string, g *v.GroupContract) (skipped, handled []string) {
	e.t.Helper()
	for d := e.pull(name, g); d != nil; d = e.pull(name, g) {
		for i, rec := range d.GetGrant().GetRecords() {
			if slices.Contains(d.GetSkipped(), uint32(i)) {
				skipped = append(skipped, rec.GetStreamId())
			} else {
				handled = append(handled, rec.GetStreamId())
			}
		}
		e.must(e.ack(name, d))
	}
	slices.Sort(skipped)
	slices.Sort(handled)
	return skipped, handled
}

func checkHandoverDurability(t *testing.T, e *handoverCell) {
	in := func(ledger string, g *v.GroupContract) *v.GroupContract {
		g.SetSkipLedger(ledger)
		return g
	}
	saved := func(g *v.GroupContract) *v.GroupContract { return in("skips", g) }
	all := func(version uint64) *v.GroupContract {
		return action(version, on("mail", "paid"), on("stock", "placed"))
	}
	e.must(e.start("orders", saved(all(1))))
	e.want("a restart with another skip ledger", e.start("orders", in("other", all(1))), cellstate.Incompatible)
	e.must(e.start("orders", saved(all(1))))
	split := func(g *v.GroupContract) *v.GroupChange {
		return replace("orders", saved(action(2, on("mail", "paid"))), v.NewGroup_builder{Subscriber: "stock", Contract: g}.Build())
	}
	for _, change := range []*v.GroupChange{
		replace("orders", all(2)), split(action(1, on("stock", "placed"))),
		replace("orders", in("other", all(2))), split(in("other", action(1, on("stock", "placed")))),
	} {
		_, err := e.beginMove("unsafe", declare(orders()), nil, change)
		if !refused(err) {
			t.Fatalf("lost the skip ledger: %v", err)
		}
	}
	_, err := e.beginMove("safe", declare(orders()), nil, split(saved(action(1, on("stock", "placed")))))
	e.must(err)
}

// checkSharedTimers splits a group in which two handlers change one timer.
func checkSharedTimers(t *testing.T, e *handoverCell) {
	split := func(left, right *v.GroupContract) *v.GroupChange {
		return replace("orders", left, v.NewGroup_builder{Subscriber: "reminders", Contract: right}.Build())
	}
	end := func(id string) *v.EndedProcessing {
		return v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: id, StreamType: "order"}.Build()
	}
	one := action(1, on("remind", "placed"), with("settle", "remind", "paid"), with("drop", "remind", "paid"), on("mail", "paid"))
	e.must(e.start("orders", one))
	before := e.state
	for what, r := range map[string]struct {
		change *v.GroupChange
		ended  []*v.EndedProcessing
	}{
		"a split that takes the owner": {change: split(
			action(2, on("settle", "paid"), with("drop", "settle", "paid"), on("mail", "paid")), action(1, on("remind", "placed")))},
		"a split that leaves the owner": {change: split(
			action(2, on("remind", "placed"), with("settle", "remind", "paid"), on("mail", "paid")), action(1, on("drop", "paid")))},
		"a split of the others without the owner": {change: split(
			action(2, on("settle", "paid"), on("mail", "paid")), action(1, on("drop", "paid"))), ended: []*v.EndedProcessing{end("remind")}},
	} {
		if op, err := e.beginMove("no", declare(orders()), r.ended, r.change); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s = %v %v", what, op, err)
		}
	}
	if e.read(); !proto.Equal(before, e.state) {
		t.Fatal("a refused change left", e.state)
	}

	// All of them may go. The timer keeps its name, its stream and its due time.
	e.place("a", 0, placed, paid)
	d := e.pull("orders", one)
	first := d.GetGrant().GetRecords()[0].GetPosition()
	e.must(e.timer("orders", d.GetGrant().GetGrantId(), first, "remind", "remind", "unpaid", time.Hour))
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[1].GetPosition(), Error: "no"}.Build()))
	left, right := action(2, on("mail", "paid")), action(1, on("remind", "placed"), with("settle", "remind", "paid"), with("drop", "remind", "paid"))
	e.finish(e.mustMove("split", declare(orders()), split(left, right)))
	e.must(e.start("orders", left))
	e.must(e.start("reminders", right))
	waiting := func() int {
		t.Helper()
		out, err := cellstate.Schedules(t.Context(), e, store.ScheduleFilter{Owner: store.TimerOwner{Kind: store.TimerOfAction, Name: "remind"}})
		e.must(err)
		return len(out)
	}
	d = e.next("orders", left)
	second := d.GetGrant().GetRecords()[0].GetPosition()
	for _, id := range []string{"mail", "settle"} {
		e.want("a timer of the other group", e.timer("orders", d.GetGrant().GetGrantId(), second, id, "remind", "unpaid", 0), code(connect.CodeFailedPrecondition))
	}
	if waiting() != 1 {
		t.Fatal("the timer is gone")
	}
	d = e.next("reminders", right)
	e.must(e.timer("reminders", d.GetGrant().GetGrantId(), second, "settle", "remind", "unpaid", 0))
	if waiting() != 0 {
		t.Fatal("the new owner did not cancel the timer")
	}
}

// checkHandoverOptional makes an optional handler required and the other way
// around. What was skipped before stays skipped.
func checkHandoverOptional(t *testing.T, e *handoverCell) {
	one, two := action(1, may("mail", "paid")), action(2, on("mail", "paid"))
	refused := code(connect.CodeFailedPrecondition)
	e.must(e.start("orders", one))
	for _, id := range []string{"a", "b", "c"} {
		e.place(id, 0, paid)
	}
	failed := e.fail("orders", one)
	e.must(e.skip("orders", failed["a"]))
	op := e.mustMove("require", declare(orders(), need("orders", two, "mail", "paid")), replace("orders", two))
	e.want("an event before its handler is required", e.commit(e.order(orders(), "d", 0, paid)), emission.IsClosed)
	e.must(e.skip("orders", failed["b"])) // The former contract holds until the freeze.
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FREEZING {
		t.Fatal(out, err)
	}
	e.want("a skip while the group is frozen", e.skip("orders", failed["c"]), refused)
	e.finishFrom(op)
	e.want("a skip of a required handler", e.skip("orders", failed["c"]), refused)
	e.must(e.start("orders", two))
	if skipped, handled := e.left("orders", two); !slices.Equal(skipped, []string{"a", "b"}) || !slices.Equal(handled, []string{"c"}) {
		t.Fatalf("the new owner skipped %v and handled %v", skipped, handled)
	}
	e.place("d", 0, paid)
	failed = e.fail("orders", two)
	e.want("a skip of required work", e.skip("orders", failed["d"]), refused)

	// The obligation does not end because the handler may decline now.
	three := action(3, may("mail", "paid"))
	op = e.mustMove("relax", declare(orders()), replace("orders", three))
	if !slices.Equal(op.GetDraining(), []string{"orders"}) {
		t.Fatal("nobody waits for the required events:", op)
	}
	_, err := e.freeze(op)
	e.want("a freeze beside a required event", err, emission.IsDraining)
	// A resume retries it.
	for _, paused := range []bool{true, false} {
		_, err = e.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "orders", Paused: paused}.Build())
		e.must(err)
	}
	if _, handled := e.left("orders", two); !slices.Equal(handled, []string{"d"}) {
		t.Fatal("handled", handled)
	}
	e.finish(op)
	e.want("an event whose handler may decline it", e.commit(e.order(orders(), "e", 0, paid)), emission.IsRefused)
	four := action(4, may("mail", "paid"))
	op, err = e.beginMove("end", declare(orders()), []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: "mail", StreamType: "order"}.Build()}, replace("orders", four))
	e.must(err)
	e.finish(op)
	e.must(e.start("orders", four))
	e.place("e", 0, paid)
	e.must(e.skip("orders", e.fail("orders", four)["e"]))
}

// checkHandoverOmission changes the owner of a View while an operator omits an
// event. The former contract has to finish the omission.
func checkHandoverOmission(t *testing.T, e *handoverCell) {
	view := func(batch bool) *v.GroupContract {
		return v.GroupContract_builder{View: true, Batch: batch, Generation: "first", SkipLedger: "skips", Handlers: []*v.GroupHandler{on("", "paid")}}.Build()
	}
	one, two := view(false), view(true)
	e.must(e.start("totals@v1", one))
	swapped := view(true)
	swapped.SetSkipLedger("other")
	_, err := e.beginMove("swapped", declare(orders()), nil, replace("totals@v1", swapped))
	e.want("a View with another skip ledger", err, refused)
	e.place("a", 0, paid)
	e.place("b", 0, paid)
	failed := e.fail("totals@v1", one)
	omit := func(id string, result recovery.SkipResult) error {
		o := cellstate.Omission{
			Skip:       recovery.ViewSkip{View: "totals", Generation: "first", Position: failed[id], Operation: "omit-" + id, Source: "ledger", Epoch: e.epoch},
			Subscriber: "totals@v1", Contract: cellstate.ContractID(one), Actor: "operator",
		}
		_, err := o.Change(t.Context(), e, result)
		return err
	}
	op := e.mustMove("two", declare(orders()), replace("totals@v1", two))
	e.must(omit("a", recovery.Preparing))
	_, err = e.freeze(op)
	e.want("a freeze beside a pending omission", err, emission.IsDraining)
	e.must(omit("a", recovery.Omitted))
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FREEZING {
		t.Fatal(out, err)
	}
	e.want("an omission while the group is frozen", omit("b", recovery.Preparing), code(connect.CodeFailedPrecondition))
	e.finishFrom(op)
	e.want("an omission under the former contract", omit("b", recovery.Preparing), code(connect.CodeFailedPrecondition))
	e.must(e.start("totals@v1", two))
	if skipped, handled := e.left("totals@v1", two); !slices.Equal(skipped, []string{"a"}) || !slices.Equal(handled, []string{"b"}) {
		t.Fatalf("the new owner skipped %v and handled %v", skipped, handled)
	}
}

// checkReconcileDuringFreeze loses the reply to a send on the last grant.
// A freeze stops new grants but leaves the outstanding one alive.
func checkReconcileDuringFreeze(t *testing.T, e *handoverCell) {
	one, two := action(1, on("send", "paid")), action(2, on("send", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	grant := e.pull("orders", one).GetGrant()
	r := effectRequest("orders", grant.GetGrantId(), grant.GetRecords()[0].GetPosition(), e.epoch)
	s := sending{name: "orders", send: r.GetSend()}
	before := s.evidence(t, e)
	op := e.mustMove("two", declare(orders()), replace("orders", two))
	_, err := e.freeze(op)
	e.must(err)
	_, err = e.RecordEffect(t.Context(), r)
	e.must(err)
	now := s.evidence(t, e)
	_, err = e.ReconcileEffect(t.Context(), now)
	e.want("a live grant during a freeze", err, refused)
	_, err = e.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: "orders", GrantId: grant.GetGrantId()}.Build())
	e.must(err)
	_, err = e.ReconcileEffect(t.Context(), before)
	e.want("evidence from before the freeze", err, code(connect.CodeAborted))
	_, err = e.ReconcileEffect(t.Context(), now)
	e.must(err)
	e.finishFrom(op)
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{"a": "1"})
}

// checkHandoverRelease lets a worker give its grant back to a frozen group.
func checkHandoverRelease(t *testing.T, e *handoverCell) {
	one, two := action(1, on("ship", "paid")), action(2, on("ship", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	d := e.pull("orders", one)
	op := e.mustMove("two", declare(orders()), replace("orders", two))
	if _, err := e.freeze(op); err != nil {
		t.Fatal(err)
	}
	_, err := e.freeze(op)
	e.want("a fence around a worker", err, emission.IsDraining)
	_, err = e.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: "orders", GrantId: d.GetGrant().GetGrantId()}.Build())
	e.must(err)
	e.finishFrom(op)
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{"a": "1"})
}

// checkSplitRetries splits a group whose failure is from the generation that the
// new group starts in. The new one still has to try the event.
func checkSplitRetries(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	e.must(e.start("orders", one))
	for _, paused := range []bool{true, false} {
		_, err := e.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "orders", Paused: paused}.Build())
		e.must(err)
	}
	e.place("a", 0, paid)
	e.fail("orders", one)
	e.finish(e.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build())))
	for name, g := range map[string]*v.GroupContract{"orders": left, "mails": right} {
		e.must(e.start(name, g))
		e.wantHandled(name, g, map[string]string{"a": "1"})
	}
}
