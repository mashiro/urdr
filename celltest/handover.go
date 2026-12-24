package celltest

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// runHandover checks what a change of the owner may do to work that others have
// begun, and that nothing in between leaves two owners or none.
func runHandover(t *testing.T, open func(*testing.T) urdr.Cell) {
	for name, check := range map[string]func(*testing.T, *handoverCell){
		"replace":     checkReplace,
		"late-worker": checkLateWorker,
		"abort":       checkHandoverAbort,
		"split":       checkSplit,
		"split-pages": checkSplitPages,
		"split-large": checkSplitLarge,
		"split-gone":  checkSplitDeleted,
		"split-skips": checkSplitSkips,
		"effects":     checkHandoverEffects,
		"rollback":    checkRollback,
		"last-ack":    checkLastAck,
		"refusals":    checkHandoverRefusals,
		"late-stage":  checkLateStage,
		"shard-order": checkHandoverOrder,
		"mixed":       checkSplitMixed,
		"ownerless":   checkOwnerlessWork,
		"view":        checkReplaceView,
		"conversion":  checkHandoverConversion,
		"timers":      checkSharedTimers,
		"durability":  checkHandoverDurability,
		"reconcile":   checkReconcileDuringFreeze,
		"optional":    checkHandoverOptional,
		"omission":    checkHandoverOmission,
		"release":     checkHandoverRelease,
		"retries":     checkSplitRetries,
		"fixed":       checkHandoverFixed,
		"fixed-end":   checkHandoverFixedEnd,
		"waits":       checkHandoverWaits,
		"waits-end":   checkHandoverWaitsEnd,
		"waits-add":   checkHandoverWaitsAdd,
		"waits-view":  checkHandoverWaitsView,
		"status":      checkHandoverStatus,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := open(t)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			e := &emissionCell{Cell: c, t: t}
			e.read()
			e.extend(declare(orders()))
			check(t, &handoverCell{emissionCell: e})
		})
	}
}

type handoverCell struct{ *emissionCell }

// on is a handler with a processing ID, or of a View without one.
func on(id string, cases ...string) *v.GroupHandler {
	return v.GroupHandler_builder{ProcessingId: id, StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: cases}.Build()
}

func action(revision uint64, handlers ...*v.GroupHandler) *v.GroupContract {
	return v.GroupContract_builder{Revision: revision, Handlers: handlers}.Build()
}

func (e *handoverCell) start(name string, g *v.GroupContract) error {
	_, err := e.StartSubscriber(e.t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: g}.Build())
	return err
}

func need(name string, g *v.GroupContract, id string, cases ...string) *v.RequiredProcessing {
	return v.RequiredProcessing_builder{Subscriber: name, ContractId: cellstate.ContractID(g), ProcessingId: id, StreamType: "order", Cases: cases}.Build()
}

func replace(name string, g *v.GroupContract, split ...*v.NewGroup) *v.GroupChange {
	return v.GroupChange_builder{Subscriber: name, Contract: g, Split: split}.Build()
}

func (e *handoverCell) beginMove(id string, declared *v.EmissionContract, ended []*v.EndedProcessing, changes ...*v.GroupChange) (*v.EmissionOperation, error) {
	out, err := e.BeginEmissionChange(e.t.Context(), v.BeginEmissionChangeRequest_builder{SourceEpoch: e.epoch, OperationId: id, Declared: declared, Ended: ended, Groups: changes, Actor: operator}.Build())
	if err == nil {
		e.read()
	}
	return out.GetOperation(), err
}

func (e *handoverCell) mustMove(id string, declared *v.EmissionContract, changes ...*v.GroupChange) *v.EmissionOperation {
	e.t.Helper()
	op, err := e.beginMove(id, declared, nil, changes...)
	e.must(err)
	return op
}

func (e *handoverCell) freeze(op *v.EmissionOperation) (*v.EmissionOperation, error) {
	out, err := e.FreezeGroups(e.t.Context(), v.FreezeGroupsRequest_builder{Stage: e.at(op)}.Build())
	return out.GetOperation(), err
}

// frozen freezes the groups when no worker has a grant.
func (e *handoverCell) frozen(op *v.EmissionOperation) {
	e.t.Helper()
	for _, want := range []v.EmissionOperation_Stage{v.EmissionOperation_STAGE_FREEZING, v.EmissionOperation_STAGE_FROZEN, v.EmissionOperation_STAGE_FROZEN} {
		if out, err := e.freeze(op); err != nil || out.GetStage() != want {
			e.t.Fatal(out, err, want)
		}
	}
}

func (e *handoverCell) move(op *v.EmissionOperation, cursor string) (*v.EmissionOperation, error) {
	out, err := e.MoveGroups(e.t.Context(), v.MoveGroupsRequest_builder{Stage: e.at(op), Cursor: cursor}.Build())
	return out.GetOperation(), err
}

func (e *handoverCell) moved(op *v.EmissionOperation) (pages int) {
	e.t.Helper()
	for cursor := ""; ; pages++ {
		out, err := e.move(op, cursor)
		e.must(err)
		if out.GetMoved() {
			return pages + 1
		}
		if cursor == out.GetMoveCursor() {
			e.t.Fatal("the handover stands still at", cursor)
		}
		cursor = out.GetMoveCursor()
	}
}

func (e *handoverCell) finish(op *v.EmissionOperation) {
	e.t.Helper()
	e.frozen(op)
	e.moved(op)
	e.must(e.activate(op))
	e.read()
}

// pull returns the next grant of a group, or nil. It fails the test if another
// contract is in charge.
func (e *handoverCell) pull(name string, g *v.GroupContract) *v.PullDeliveryResponse {
	e.t.Helper()
	out, err := e.PullDelivery(e.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, ContractId: cellstate.ContractID(g), MaxParked: 1000}.Build())
	if err != nil || out.GetSuperseded() {
		e.t.Fatal(out, err)
	}
	if out.GetGrant().GetGrantId() == "" {
		return nil
	}
	return out
}

// next waits for a retry to be due.
func (e *handoverCell) next(name string, g *v.GroupContract) *v.PullDeliveryResponse {
	e.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if d := e.pull(name, g); d != nil {
			return d
		}
	}
	e.t.Fatal(name, "gets no grant")
	return nil
}

func (e *handoverCell) superseded(name string, g *v.GroupContract) {
	e.t.Helper()
	out, err := e.PullDelivery(e.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, ContractId: cellstate.ContractID(g)}.Build())
	if err != nil || !out.GetSuperseded() {
		e.t.Fatal("a worker of a former contract goes on:", out, err)
	}
}

func (e *handoverCell) ack(name string, d *v.PullDeliveryResponse, park ...*v.ParkedEvent) error {
	_, err := e.Ack(e.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), Park: park, MaxBackoffMillis: 1}.Build())
	return err
}

// read acknowledges what a group gets and returns the events by stream.
func (e *handoverCell) handle(name string, g *v.GroupContract) map[string]string {
	e.t.Helper()
	got := map[string]string{}
	for d := e.pull(name, g); d != nil; d = e.pull(name, g) {
		for _, rec := range d.GetGrant().GetRecords() {
			got[rec.GetStreamId()] += fmt.Sprint(rec.GetVersion())
		}
		e.must(e.ack(name, d))
	}
	return got
}

// place stores events of a stream.
func (e *handoverCell) place(id string, version uint64, numbers ...int32) {
	e.t.Helper()
	e.must(e.commit(e.order(orders(), id, version, numbers...)))
}

func (e *handoverCell) wantHandled(name string, g *v.GroupContract, want map[string]string) {
	e.t.Helper()
	if got := e.handle(name, g); fmt.Sprint(got) != fmt.Sprint(want) {
		e.t.Fatalf("%s got %v, want %v", name, got, want)
	}
}

// stepRequest records a step whose result names the group, and finds the first
// result otherwise.
func stepRequest(name, grant, position, epoch, id, step string) *v.RecordEffectRequest {
	return v.RecordEffectRequest_builder{Subscriber: name, GrantId: grant, SourceEpoch: epoch, Step: v.ActionStep_builder{
		Position: position, ProcessingId: id, Name: step, ResultType: "test.Name", Value: []byte(name),
	}.Build()}.Build()
}

func (e *handoverCell) step(name, grant, position, id, step string) error {
	_, err := e.RecordEffect(e.t.Context(), stepRequest(name, grant, position, e.epoch, id, step))
	return err
}

// timer sets a timer of an owner, or cancels it without a delay.
func (e *handoverCell) timer(name, grant, position, id, owner, timer string, after time.Duration) error {
	r := v.TimerReaction_builder{Subscriber: name, GrantId: grant, Position: position, ProcessingId: id}
	if after > 0 {
		r.Schedule = scheduledRequest(name, time.Now().Add(after))
	}
	_, err := e.ChangeTimer(e.t.Context(), v.ChangeTimerRequest_builder{SourceEpoch: e.epoch, Reaction: r.Build(),
		Timer: cellstate.NameMessage(store.TimerName{Kind: store.TimerOfAction, Owner: owner, Command: "add", ID: timer}),
	}.Build())
	return err
}

// checkReplace gives a group another contract while a worker of the former
// release is busy and others store events.
func checkReplace(t *testing.T, e *handoverCell) {
	one, two := action(1, on("ship", "paid")), action(2, on("ship", "paid"), on("mail", "placed"))
	e.must(e.start("orders", one))
	e.place("a", 0, placed, paid)
	busy := e.pull("orders", one)
	op := e.mustMove("two", declare(orders()), replace("orders", two))
	if err := e.start("orders", two); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("the new contract started before the change:", err)
	}
	again, err := e.beginMove("two", declare(orders()), nil, replace("orders", two))
	if err != nil || !proto.Equal(op, again) {
		t.Fatal(again, err)
	}
	_, err = e.beginMove("two", declare(orders()), nil)
	e.want("the operation without its groups", err, code(connect.CodeFailedPrecondition))
	e.want("an activation without the handover", e.activate(op), code(connect.CodeFailedPrecondition))

	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FREEZING {
		t.Fatal(out, err)
	}
	e.place("b", 0, paid)
	e.must(e.start("orders", one)) // A restart of the former release.
	if d := e.pull("orders", one); d != nil {
		t.Fatal("a frozen group got", d)
	}
	_, err = e.RenewGrant(t.Context(), v.RenewGrantRequest_builder{Subscriber: "orders", GrantId: busy.GetGrant().GetGrantId()}.Build())
	e.want("a renewal", err, code(connect.CodeAborted))
	_, err = e.freeze(op)
	e.want("a fence around a worker", err, emission.IsDraining)
	_, err = e.move(op, "")
	e.want("a move without a fence", err, code(connect.CodeFailedPrecondition))
	e.must(e.ack("orders", busy)) // The worker may finish.
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FROZEN {
		t.Fatal(out, err)
	}
	if d := e.pull("orders", one); d != nil {
		t.Fatal("a frozen group got", d)
	}
	e.must(e.activate(op))
	e.must(e.activate(op)) // The answer got lost.
	e.read()

	e.superseded("orders", one)
	if err := e.start("orders", one); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("the former contract started again:", err)
	}
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{"b": "1"})
	if err := e.start("other", action(1, on("mail", "placed"))); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("a processing ID has two owners:", err)
	}
}

// checkLateWorker takes the grants from workers that never answer. Whatever
// they do later must fail, whichever way the operation ends.
func checkLateWorker(t *testing.T, e *handoverCell) {
	one, two := action(1, on("send", "paid")), action(2, on("send", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	busy := e.pull("orders", one)
	id, rec := busy.GetGrant().GetGrantId(), busy.GetGrant().GetRecords()[0]
	effect := effectRequest("orders", id, rec.GetPosition(), e.epoch)
	timer := func(name string) error {
		return e.timer("orders", id, rec.GetPosition(), "send", "send", name, time.Hour)
	}
	step := func(name string) error { return e.step("orders", id, rec.GetPosition(), "send", name) }
	op := e.mustMove("two", declare(orders()), replace("orders", two))
	if _, err := e.freeze(op); err != nil {
		t.Fatal(err)
	}
	// It has not lost its grant yet.
	e.must(timer("frozen"))
	e.must(step("frozen"))
	late := func(when string) {
		t.Helper()
		e.want("an acknowledgement "+when, e.ack("orders", busy), code(connect.CodeAborted))
		_, err := e.RenewGrant(t.Context(), v.RenewGrantRequest_builder{Subscriber: "orders", GrantId: id}.Build())
		e.want("a renewal "+when, err, code(connect.CodeAborted))
		_, err = e.RecordEffect(t.Context(), effect)
		e.want("an effect "+when, err, code(connect.CodeAborted))
		e.want("a timer "+when, timer(when), code(connect.CodeAborted))
		e.want("a step "+when, step(when), code(connect.CodeAborted))
		_, err = e.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: "orders", GrantId: id}.Build())
		e.want("a release "+when, err, code(connect.CodeAborted))
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		out, err := e.freeze(op)
		if err == nil && out.GetStage() == v.EmissionOperation_STAGE_FROZEN {
			break
		}
		if !emission.IsDraining(err) || time.Now().After(deadline) {
			t.Fatal(out, err)
		}
	}
	late("after the fence")
	e.moved(op)
	e.must(e.activate(op))
	late("after the change")
	e.must(e.start("orders", two))
	d := e.pull("orders", two)
	if len(d.GetGrant().GetRecords()) != 1 || d.GetGrant().GetRecords()[0].GetPosition() != rec.GetPosition() {
		t.Fatal("the new owner did not get the event again:", d)
	}
	late("beside the new owner")
	effect.SetGrantId(d.GetGrant().GetGrantId())
	if out, err := e.RecordEffect(t.Context(), effect); err != nil || !out.GetStarted() {
		t.Fatal(out, err)
	}
	effect.SetAfter(1)
	effect.SetDecision(decided(effect.GetSend()))
	if _, err := e.RecordEffect(t.Context(), effect); err != nil {
		t.Fatal(err)
	}
	e.must(e.ack("orders", d))
}

// checkHandoverAbort goes back at every stage.
func checkHandoverAbort(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	split := replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build())
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	d := e.pull("orders", one)
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()))
	for i, stop := range []func(*v.EmissionOperation){
		func(*v.EmissionOperation) {},
		func(op *v.EmissionOperation) {
			if _, err := e.freeze(op); err != nil {
				t.Fatal(err)
			}
		},
		func(op *v.EmissionOperation) {
			e.frozen(op)
			e.want("an activation without the move", e.activate(op), code(connect.CodeFailedPrecondition))
		},
		func(op *v.EmissionOperation) { e.frozen(op); e.moved(op) },
	} {
		op := e.mustMove(fmt.Sprint("split-", i), declare(orders()), split)
		stop(op)
		e.must(e.abort(op))
		e.must(e.abort(op))
		e.read()
		_, err := e.freeze(op)
		e.want("a freeze after the abort", err, code(connect.CodeFailedPrecondition))
		if out, err := e.move(op, ""); err == nil {
			t.Fatal("a move after the abort:", out)
		}
		e.want("an activation after the abort", e.activate(op), code(connect.CodeFailedPrecondition))
		// Nothing is left of the other group, and the first one goes on.
		state, err := e.GetState(t.Context(), v.GetStateRequest_builder{Subscriber: "mails", Keys: []string{cellstate.ContractKey("mails")}}.Build())
		if err != nil || state.GetGeneration() != 0 || state.GetEntries()[0].GetVersion() != 0 {
			t.Fatal(state, err)
		}
		for j := range e.Shards() {
			if out, err := cellstate.Scan(t.Context(), e, j, cellstate.Failing("mails"), "", 1); err != nil || len(out) > 0 {
				t.Fatal(out, err)
			}
		}
		e.must(e.start("orders", one))
		if d := e.next("orders", one); d.GetGrant().GetRecords()[0].GetStreamId() != "a" || e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()) != nil {
			t.Fatal("the group lost its parked stream:", d)
		}
	}
	e.finish(e.mustMove("split", declare(orders()), split))
	e.must(e.start("mails", right))
	e.wantHandled("mails", right, map[string]string{"a": "1"})
}

// checkSplit takes a processing ID out of a group that has parked and unread
// events. Both groups go on where the first one stopped.
func checkSplit(t *testing.T, e *handoverCell) {
	ctx := t.Context()
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	e.must(e.start("orders", one))
	e.place("done", 0, paid)
	e.wantHandled("orders", one, map[string]string{"done": "1"})
	e.place("bad", 0, paid, paid)
	d := e.pull("orders", one)
	first := d.GetGrant().GetRecords()[0]
	e.must(e.step("orders", d.GetGrant().GetGrantId(), first.GetPosition(), "mail", "sent"))
	e.must(e.timer("orders", d.GetGrant().GetGrantId(), first.GetPosition(), "mail", "mail", "remind", time.Hour))
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: first.GetPosition(), Error: "no"}.Build()))
	e.place("next", 0, paid)

	op := e.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build()))
	if err := e.start("mails", right); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("the new group started before the change:", err)
	}
	e.frozen(op)
	if err := e.start("mails", right); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("the new group started before the change:", err)
	}
	if d := e.pull("mails", right); d != nil {
		t.Fatal("the new group got events before the change:", d)
	}
	e.moved(op)
	e.must(e.activate(op))

	e.superseded("orders", one)
	e.must(e.start("orders", left))
	e.must(e.start("mails", right))
	for name, g := range map[string]*v.GroupContract{"orders": left, "mails": right} {
		seen := ""
		for d := e.pull(name, g); d != nil; d = e.pull(name, g) {
			for _, rec := range d.GetGrant().GetRecords() {
				seen += fmt.Sprint(rec.GetStreamId(), rec.GetVersion(), " ")
			}
			if d.GetGrant().GetRecords()[0].GetPosition() == first.GetPosition() {
				grant := d.GetGrant().GetGrantId()
				mine, other := "ship", "mail"
				if name == "mails" {
					mine, other = other, mine
				}
				e.want("a step that the group gave away", e.step(name, grant, first.GetPosition(), other, name), code(connect.CodeFailedPrecondition))
				e.want("a timer that the group gave away", e.timer(name, grant, first.GetPosition(), other, other, "remind", time.Hour), code(connect.CodeFailedPrecondition))
				e.must(e.step(name, grant, first.GetPosition(), mine, name))
				if name == "mails" {
					// The new owner finds what the former one has recorded.
					out, err := e.RecordEffect(ctx, stepRequest(name, grant, first.GetPosition(), e.epoch, mine, "sent"))
					if err != nil || string(out.GetStepValue()) != "orders" {
						t.Fatal("the new owner does not find the step:", out, err)
					}
				}
			}
			for _, rec := range d.GetGrant().GetRecords() {
				// The timer belongs to the processing ID and to the stream that set
				// it, and only the new owner changes it.
				if name == "mails" && rec.GetStreamId() == "bad" && rec.GetVersion() == 2 {
					e.must(e.timer(name, d.GetGrant().GetGrantId(), rec.GetPosition(), "mail", "mail", "remind", 0))
				}
			}
			e.must(e.ack(name, d))
		}
		got := strings.Fields(seen)
		slices.Sort(got)
		if fmt.Sprint(got) != "[bad1 bad2 next1]" {
			t.Fatalf("%s got %v", name, got)
		}
	}
	e.want("the group that has both again", e.start("orders", one), code(connect.CodeFailedPrecondition))
	if left, err := cellstate.Schedules(ctx, e, store.ScheduleFilter{Owner: store.TimerOwner{Kind: store.TimerOfAction, Name: "mail"}}); err != nil || len(left) > 0 {
		t.Fatal("the new owner did not cancel the timer:", left, err)
	}
}

// checkSplitPages stops between the pages of a split.
func checkSplitPages(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	e.must(e.start("orders", one))
	want := map[string]string{}
	const streams = 300
	for i, n := 0, 0; n < streams; i++ {
		// One shard keeps them all, so that a page ends within it.
		if id := fmt.Sprint("s", i); store.Shard(store.StreamRef{Type: "order", ID: id}, e.Shards()) == 0 {
			e.place(id, 0, paid)
			want[id], n = "1", n+1
		}
	}
	// A retry can come due before the last events were read, and fails again.
	for parked := map[string]bool{}; len(parked) < streams; {
		d := e.pull("orders", one)
		var park []*v.ParkedEvent
		for _, rec := range d.GetGrant().GetRecords() {
			park = append(park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "no"}.Build())
			parked[rec.GetStreamId()] = true
		}
		_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "orders", GrantId: d.GetGrant().GetGrantId(), Park: park, MaxBackoffMillis: 3600_000}.Build())
		e.must(err)
	}
	op := e.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build()))
	e.frozen(op)
	page, err := e.move(op, "")
	if err != nil || page.GetMoved() || page.GetMoveCursor() == "" {
		t.Fatal(page, err)
	}
	// A repeated page changes nothing, and neither does one that is far ahead.
	for _, cursor := range []string{"", "9999/x"} {
		if again, err := e.move(op, cursor); err != nil || !proto.Equal(page, again) {
			t.Fatal(again, err)
		}
	}
	e.want("an activation between the pages", e.activate(op), code(connect.CodeFailedPrecondition))
	for cursor := page.GetMoveCursor(); !page.GetMoved(); cursor = page.GetMoveCursor() {
		if page, err = e.move(op, cursor); err != nil {
			t.Fatal(err)
		}
	}
	e.must(e.activate(op))
	e.must(e.start("orders", left))
	e.must(e.start("mails", right))
	e.wantHandled("orders", left, want)
	e.wantHandled("mails", right, want)
}

// checkSplitLarge splits a group whose failures do not fit into one
// transaction of every storage.
func checkSplitLarge(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	e.must(e.start("orders", one))
	parked, text := map[string]string{}, strings.Repeat("x", 512<<10)
	for i, id := 0, "s0"; len(parked) < 24; id = fmt.Sprint("s", i) {
		if len(parked) == i {
			e.place(id, 0, paid)
			i++
		}
		// A retry of another stream can come first, and fails again.
		d := e.next("orders", one)
		for _, rec := range d.GetGrant().GetRecords() {
			parked[rec.GetStreamId()] = "1"
		}
		_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "orders", GrantId: d.GetGrant().GetGrantId(), Park: []*v.ParkedEvent{
			v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: text}.Build(),
		}, MaxBackoffMillis: 3600_000}.Build())
		e.must(err)
	}
	op := e.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build()))
	e.finish(op)
	e.must(e.start("mails", right))
	e.wantHandled("mails", right, parked)
}

// checkSplitDeleted erases a parked stream after the split has copied it.
func checkSplitDeleted(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	e.place("b", 0, paid)
	for d := e.pull("orders", one); d != nil; d = e.pull("orders", one) {
		var park []*v.ParkedEvent
		for _, rec := range d.GetGrant().GetRecords() {
			park = append(park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "no"}.Build())
		}
		_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "orders", GrantId: d.GetGrant().GetGrantId(), Park: park, MaxBackoffMillis: 3600_000}.Build())
		e.must(err)
		// A backoff can be short, so stop at a retry.
		if len(d.GetGrant().GetRecords()) == 1 && d.HasFailure() {
			break
		}
	}
	op := e.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build()))
	e.frozen(op)
	erase := func(id string, ignored ...string) error {
		_, err := e.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: id, IgnoredSubscribers: ignored}.Build())
		return err
	}
	e.want("the deletion of a stream that the group has parked", erase("a"), code(connect.CodeFailedPrecondition))
	e.moved(op)
	e.want("the deletion of a stream that the new group has parked", erase("a", "orders"), code(connect.CodeFailedPrecondition))
	e.must(erase("a", "orders", "mails"))
	e.must(e.activate(op))
	e.must(e.start("orders", left))
	e.must(e.start("mails", right))
	e.wantHandled("orders", left, map[string]string{"b": "1"})
	e.wantHandled("mails", right, map[string]string{"b": "1"})
}

// checkSplitSkips splits a group whose shard has a skipped event ahead. Neither
// half may handle the event.
func checkSplitSkips(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	e.must(e.start("orders", one))
	e.place("bad", 0, paid)
	d := e.pull("orders", one)
	bad := d.GetGrant().GetRecords()[0].GetPosition()
	_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "orders", GrantId: d.GetGrant().GetGrantId(), MaxRetries: new(uint32(0)),
		Blocked: v.ParkedEvent_builder{Position: bad, Error: "no"}.Build()}.Build())
	e.must(err)
	shard, err := e.ShardOf(bad)
	e.must(err)
	e.must(cellstate.Apply(t.Context(), e, shard, cellstate.Put(cellstate.Failing("orders"), cellstate.Failure{Position: bad, Skipped: []string{bad}}, cellstate.Any)))
	e.finish(e.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build())))
	e.must(e.start("orders", left))
	e.must(e.start("mails", right))
	for name, g := range map[string]*v.GroupContract{"orders": left, "mails": right} {
		if d := e.next(name, g); !slices.Equal(d.GetSkipped(), []uint32{0}) || d.GetGrant().GetRecords()[0].GetPosition() != bad {
			t.Errorf("%s handles the skipped event: %v", name, d)
		}
	}
}

// checkHandoverEffects leaves an effect without a known outcome to the owner
// that has sent it.
func checkHandoverEffects(t *testing.T, e *handoverCell) {
	one, two := action(1, on("send", "paid")), action(2, on("send", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	d := e.pull("orders", one)
	pos := d.GetGrant().GetRecords()[0].GetPosition()
	r := effectRequest("orders", d.GetGrant().GetGrantId(), pos, e.epoch)
	record := func() {
		t.Helper()
		if _, err := e.RecordEffect(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	op := e.mustMove("two", declare(orders()), replace("orders", two))
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FREEZING {
		t.Fatal(out, err)
	}
	// The last worker starts it while the group is freezing.
	record()
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: pos, Error: "no answer"}.Build()))
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_CLOSED {
		t.Fatal(out, err)
	}
	_, err := e.freeze(op)
	e.want("a freeze beside an effect without an outcome", err, emission.IsDraining)
	d = e.next("orders", one)
	r.SetGrantId(d.GetGrant().GetGrantId())
	r.SetAfter(1)
	r.SetDecision(decided(r.GetSend()))
	record()
	e.must(e.ack("orders", d))
	e.finish(op)
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{})
}

// checkRollback goes back to a release without the handler of required work.
func checkRollback(t *testing.T, e *handoverCell) {
	one, two := action(1, on("mail", "placed")), action(2, on("mail", "placed"), on("ship", "paid"))
	ship := need("orders", two, "ship", "paid")
	e.must(e.start("orders", one))
	op := e.mustMove("forward", declare(orders(), ship), replace("orders", two))
	e.finish(op)
	e.must(e.start("orders", two))
	e.place("a", 0, placed, paid)

	op = e.mustMove("back", declare(orders()), replace("orders", one))
	if !slices.Equal(op.GetDraining(), []string{"orders"}) {
		t.Fatal(op)
	}
	e.want("a required event during the change", e.commit(e.order(orders(), "a", 2, paid)), emission.IsClosed)
	_, err := e.freeze(op)
	e.want("a freeze before the last event", err, emission.IsDraining)
	d := e.pull("orders", two)
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[1].GetPosition(), Error: "no"}.Build()))
	_, err = e.freeze(op)
	e.want("a freeze beside a parked event", err, emission.IsDraining)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if e.handle("orders", two); time.Now().After(deadline) {
			t.Fatal("no retry")
		}
		if out, err := e.freeze(op); err == nil && out.GetStage() == v.EmissionOperation_STAGE_FREEZING {
			break
		} else if !emission.IsDraining(err) {
			t.Fatal(out, err)
		}
	}
	e.finishFrom(op)

	// Nobody handles the work now, so nobody may add to it.
	refused := func() {
		t.Helper()
		e.want("an event that nobody handles", e.commit(e.order(orders(), "a", 2, paid)), emission.IsRefused)
	}
	refused()
	e.place("a", 2, placed)
	e.extend(declare(orders()))
	refused()
	if out := emission.Missing(e.contract, declare(orders(), ship)); len(out) != 1 {
		t.Fatal("the contract does not miss its owner:", out)
	}
	e.must(e.start("orders", one))
	e.wantHandled("orders", one, map[string]string{"a": "3"})
	e.want("another owner of the work", e.start("other", action(1, on("ship", "paid"))), code(connect.CodeFailedPrecondition))

	// The release that has the handler takes the work up again.
	op = e.mustMove("again", declare(orders(), ship), replace("orders", two))
	e.finish(op)
	e.place("a", 3, paid)
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{"a": "4"})

	// Or the business ends it.
	op, err = e.beginMove("end", declare(orders()), []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: "ship", StreamType: "order"}.Build()}, replace("orders", one))
	e.must(err)
	e.finish(op)
	e.place("a", 4, paid)
	e.must(e.start("other", action(1, on("ship", "paid"))))
}

// finishFrom ends an operation whose groups are freezing.
func (e *handoverCell) finishFrom(op *v.EmissionOperation) {
	e.t.Helper()
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FROZEN {
		e.t.Fatal(out, err)
	}
	e.moved(op)
	e.must(e.activate(op))
	e.read()
}

// checkLastAck parks a required event after the freeze. Its former owner has to
// handle it, so the group goes on.
func checkLastAck(t *testing.T, e *handoverCell) {
	one, two := action(1, on("mail", "placed")), action(2, on("mail", "placed"), on("ship", "paid"))
	e.must(e.start("orders", two))
	e.finish(e.mustMove("require", declare(orders(), need("orders", action(3, two.GetHandlers()...), "ship", "paid")), replace("orders", action(3, two.GetHandlers()...))))
	two.SetRevision(3)
	e.must(e.start("orders", two))
	e.place("a", 0, paid)
	d := e.pull("orders", two)
	// A retry can take a later event of its stream too, so park it first.
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()))
	op := e.mustMove("back", declare(orders()), replace("orders", one))
	d = e.next("orders", two)
	_, err := e.freeze(op)
	e.want("a freeze beside a grant with the last event", err, emission.IsDraining)
	e.must(e.ack("orders", d))
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FREEZING {
		t.Fatal(out, err)
	}
	e.finishFrom(op)
	e.want("an event that nobody handles", e.commit(e.order(orders(), "a", 1, paid)), emission.IsRefused)
}

// checkHandoverRefusals asks for what no new owner could go on with.
func checkHandoverRefusals(t *testing.T, e *handoverCell) {
	ctx := t.Context()
	one := action(1, on("ship", "paid"), on("mail", "placed"))
	e.must(e.start("orders", one))
	e.must(e.start("taken", action(1, on("other", "paid"))))
	view := v.GroupContract_builder{View: true, Handlers: []*v.GroupHandler{on("", "paid")}}.Build()
	e.must(e.start("totals", view))
	e.must(e.start("totals@v1", generation("one", "paid")))
	if _, err := e.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "reactor"}.Build()); err != nil {
		t.Fatal(err)
	}
	e.place("a", 0, paid)
	before := e.state
	split := func(name string, g *v.GroupContract) *v.NewGroup {
		return v.NewGroup_builder{Subscriber: name, Contract: g}.Build()
	}
	union, typ := on("ship", "paid"), on("ship", "paid")
	union.SetEventUnion("shop.v2.OrderEvent")
	typ.SetStreamType("cart")
	converted := on("ship", "paid")
	converted.SetConversion("2")
	sharded := action(1, on("mail", "placed"))
	sharded.SetShardOrder(true)
	for what, r := range map[string]struct {
		change *v.GroupChange
		code   connect.Code
	}{
		"a group that has not started":        {replace("none", one), connect.CodeFailedPrecondition},
		"a reactor":                           {replace("reactor", one), connect.CodeFailedPrecondition},
		"an Action that becomes a View":       {replace("orders", view), connect.CodeFailedPrecondition},
		"a View with its data elsewhere":      {replace("totals@v1", generation("other", "paid")), connect.CodeFailedPrecondition},
		"another event union":                 {replace("orders", action(2, union, on("mail", "placed"))), connect.CodeFailedPrecondition},
		"another conversion":                  {replace("orders", action(2, converted, on("mail", "placed"))), connect.CodeFailedPrecondition},
		"another stream type":                 {replace("orders", action(2, typ, on("mail", "placed"))), connect.CodeFailedPrecondition},
		"a handler that is left out":          {replace("orders", action(2, on("ship", "paid"))), connect.CodeFailedPrecondition},
		"a processing ID of another group":    {replace("orders", action(2, on("ship", "paid"), on("mail", "placed"), on("other", "paid"))), connect.CodeFailedPrecondition},
		"a split of a View":                   {replace("totals", view, split("new", sharded)), connect.CodeFailedPrecondition},
		"a split under a name in use":         {replace("orders", action(2, on("ship", "paid")), split("taken", action(1, on("mail", "placed")))), connect.CodeFailedPrecondition},
		"a split under the name of a reactor": {replace("orders", action(2, on("ship", "paid")), split("reactor", action(1, on("mail", "placed")))), connect.CodeFailedPrecondition},
		"a split that adds a handler":         {replace("orders", action(2, on("ship", "paid"), on("mail", "placed")), split("new", action(1, on("more", "placed")))), connect.CodeFailedPrecondition},
		"a split that keeps the shard order":  {replace("orders", action(2, on("ship", "paid")), split("new", sharded)), connect.CodeFailedPrecondition},
		"two owners of a processing ID":       {replace("orders", one, split("new", action(1, on("mail", "placed")))), connect.CodeInvalidArgument},
		"a name twice":                        {replace("orders", action(2, on("ship", "paid")), split("orders", action(1, on("mail", "placed")))), connect.CodeInvalidArgument},
		"no contract":                         {replace("orders", nil), connect.CodeInvalidArgument},
	} {
		if op, err := e.beginMove("no", declare(orders()), nil, r.change); connect.CodeOf(err) != r.code {
			t.Errorf("%s = %v %v, want %v", what, op, err, r.code)
		}
	}
	_, err := e.beginMove("no", declare(orders()), []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: "ship", StreamType: "order"}.Build()}, replace("orders", action(2, one.GetHandlers()...)))
	e.want("the end of work that goes on", err, code(connect.CodeFailedPrecondition))
	if e.read(); !proto.Equal(before, e.state) {
		t.Fatal("a refused change left", e.state)
	}
	e.wantHandled("orders", one, map[string]string{"a": "1"})
}

// checkLateStage repeats the calls of an operation that has ended while the
// next one is under way.
func checkLateStage(t *testing.T, e *handoverCell) {
	one, two := action(1, on("ship", "paid")), action(2, on("ship", "paid"))
	e.must(e.start("orders", one))
	first := e.mustMove("first", declare(orders()), replace("orders", two))
	e.frozen(first)
	e.must(e.abort(first))
	second := e.mustMove("second", declare(orders()), replace("orders", two))
	e.frozen(second)
	e.place("a", 0, paid)
	e.must(e.abort(first)) // It only repeats its answer.
	if out, err := e.freeze(first); err == nil {
		t.Fatal("a late freeze:", out)
	}
	if out, err := e.move(first, ""); err == nil {
		t.Fatal("a late move:", out)
	}
	e.want("a late activation", e.activate(first), code(connect.CodeFailedPrecondition))
	mixed := e.at(second)
	mixed.SetNumber(first.GetNumber())
	if _, err := e.AbortEmission(t.Context(), v.AbortEmissionRequest_builder{Stage: mixed}.Build()); err == nil {
		t.Fatal("an abort with the number of another operation")
	}
	stale := e.at(second)
	stale.SetSourceEpoch("other")
	_, err := e.FreezeGroups(t.Context(), v.FreezeGroupsRequest_builder{Stage: stale}.Build())
	e.want("a stage of another epoch", err, emission.IsChanged)
	if d := e.pull("orders", one); d != nil {
		t.Fatal("a late call released the group:", d)
	}
	e.moved(second)
	e.must(e.activate(second))
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{"a": "1"})
}

// checkHandoverOrder changes a group to shard order, which cannot go around a
// parked stream.
func checkHandoverOrder(t *testing.T, e *handoverCell) {
	one, two := action(1, on("ship", "paid")), action(2, on("ship", "paid"))
	two.SetShardOrder(true)
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	d := e.pull("orders", one)
	op := e.mustMove("two", declare(orders()), replace("orders", two))
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FREEZING {
		t.Fatal(out, err)
	}
	// The last acknowledgement parks the stream, so the former group goes on.
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()))
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_CLOSED {
		t.Fatal(out, err)
	}
	_, err := e.freeze(op)
	e.want("a freeze beside a parked stream", err, emission.IsDraining)
	d = e.next("orders", one)
	e.must(e.ack("orders", d))
	e.finish(op)
	e.must(e.start("orders", two))
	e.wantHandled("orders", two, map[string]string{})
}

// checkSplitMixed splits an optional handler off from a required one while both
// have a failed event. Neither side can leave out the required work.
func checkSplitMixed(t *testing.T, e *handoverCell) {
	one := action(1, on("mail", "paid"), on("ship", "paid"))
	e.must(e.start("orders", one))
	op := e.mustMove("require", declare(orders(), need("orders", one, "ship", "paid")))
	e.must(e.activate(op))
	e.read()
	e.place("a", 0, paid)
	d := e.pull("orders", one)
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()))

	left, right := action(2, on("mail", "paid")), action(1, on("ship", "paid"))
	split := func(c *v.GroupContract) *v.NewGroup {
		return v.NewGroup_builder{Subscriber: "parcels", Contract: c}.Build()
	}
	_, err := e.beginMove("split", declare(orders(), need("orders", left, "ship", "paid")), nil, replace("orders", left, split(right)))
	e.want("a requirement on the group that gives the work away", err, code(connect.CodeFailedPrecondition))
	ship := need("parcels", right, "ship", "paid")
	op = e.mustMove("split", declare(orders(), ship), replace("orders", left, split(right)))
	if len(op.GetDraining()) != 0 {
		t.Fatal("work that goes on waits for its former owner:", op)
	}
	e.place("b", 0, paid) // Emission goes on too.
	e.finish(op)
	if out := e.contract.GetRequired(); len(out) != 1 || out[0].GetSubscriber() != "parcels" || out[0].GetContractId() != cellstate.ContractID(right) {
		t.Fatal("the required work belongs to", out)
	}
	e.must(e.start("orders", left))
	e.must(e.start("parcels", right))
	e.wantHandled("orders", left, map[string]string{"a": "1", "b": "1"})

	// The required side has not passed the event, whatever the optional one did.
	op = e.mustMove("without", declare(orders()), replace("parcels", action(2, on("other", "placed"))))
	e.want("an event that a rollback has to wait for", e.commit(e.order(orders(), "a", 1, paid)), emission.IsClosed)
	_, err = e.freeze(op)
	e.want("a freeze before the required work", err, emission.IsDraining)
	e.wantHandled("parcels", right, map[string]string{"a": "1", "b": "1"})
	e.finish(op)
}

// checkOwnerlessWork ends required work that a rollback has left without an
// owner. Only then another group can have its processing ID.
func checkOwnerlessWork(t *testing.T, e *handoverCell) {
	one, two := action(1, on("mail", "placed")), action(2, on("mail", "placed"), on("ship", "paid"))
	next := action(1, on("ship", "paid"))
	e.must(e.start("orders", two))
	op := e.mustMove("require", declare(orders(), need("orders", two, "ship", "paid")))
	e.must(e.activate(op))
	e.finish(e.mustMove("back", declare(orders()), replace("orders", one)))
	e.want("the processing ID of required work", e.start("parcels", next), code(connect.CodeFailedPrecondition))
	e.want("an event that nobody handles", e.commit(e.order(orders(), "a", 0, paid)), emission.IsRefused)
	op, err := e.beginMove("end", declare(orders()), []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: "orders", ProcessingId: "ship", StreamType: "order"}.Build()})
	e.must(err)
	e.must(e.activate(op))
	e.read()
	e.place("a", 0, paid)
	e.must(e.start("parcels", next))
	e.wantHandled("parcels", next, map[string]string{"a": "1"})
	e.must(e.start("orders", one))
}

// checkReplaceView lets a View take batches and another case. It keeps its
// position, so the application keeps its data.
func checkReplaceView(t *testing.T, e *handoverCell) {
	view := func(batch bool, cases ...string) *v.GroupContract {
		return v.GroupContract_builder{View: true, Batch: batch, Handlers: []*v.GroupHandler{on("", cases...)}}.Build()
	}
	one, two := view(false, "placed"), view(true, "placed", "paid")
	e.must(e.start("totals", one))
	e.place("a", 0, placed)
	e.wantHandled("totals", one, map[string]string{"a": "1"})
	busy := func() *v.PullDeliveryResponse { e.place("a", 1, placed); return e.pull("totals", one) }()
	op := e.mustMove("two", declare(orders()), replace("totals", two))
	if _, err := e.freeze(op); err != nil {
		t.Fatal(err)
	}
	_, err := e.freeze(op)
	e.want("a fence around a worker", err, emission.IsDraining)
	e.must(e.ack("totals", busy))
	e.finishFrom(op)
	e.superseded("totals", one)
	e.must(e.start("totals", two))
	e.place("a", 2, paid)
	e.wantHandled("totals", two, map[string]string{"a": "3"})
}

// checkHandoverConversion gives a group a new upcaster with the operation that
// installs it. The former owner handles the events that it can read.
func checkHandoverConversion(t *testing.T, e *handoverCell) {
	one := action(1, on("ship", "paid"))
	e.must(e.start("orders", one))
	e.place("a", 0, paid)
	next := orders(func(o *v.EmissionType) { o.SetConversion("v2") })
	converted := on("ship", "paid")
	converted.SetConversion("v2")
	two := action(2, converted)
	op := e.mustMove("convert", declare(next), replace("orders", two))
	if !slices.Equal(op.GetDraining(), []string{"orders"}) {
		t.Fatal(op)
	}
	e.want("an event with the former conversion", e.commit(e.order(orders(), "a", 1, paid)), emission.IsClosed)
	_, err := e.freeze(op)
	e.want("a freeze before the last event of the former conversion", err, emission.IsDraining)
	e.wantHandled("orders", one, map[string]string{"a": "1"})
	e.finish(op)
	e.must(e.start("orders", two))
	e.must(e.commit(e.order(next, "a", 1, paid)))
	e.wantHandled("orders", two, map[string]string{"a": "2"})
}

// checkRestoredHandover restores a Cell while it waits for a worker of the
// former release. Only processes of the new epoch can end the operation.
func checkRestoredHandover(t *testing.T, s Storage) {
	r := restored{s, t}
	old := &handoverCell{&emissionCell{Cell: r.open().Cell, t: t}}
	old.read()
	old.extend(declare(orders()))
	one := action(1, on("ship", "paid"), on("mail", "paid"))
	left, right := action(2, on("ship", "paid")), action(1, on("mail", "paid"))
	old.must(old.start("orders", one))
	old.place("a", 0, paid)
	busy := old.pull("orders", one)
	op := old.mustMove("split", declare(orders()), replace("orders", left, v.NewGroup_builder{Subscriber: "mails", Contract: right}.Build()))
	if _, err := old.freeze(op); err != nil {
		t.Fatal(err)
	}
	_, err := old.freeze(op)
	old.want("a fence around a worker", err, emission.IsDraining)

	storage, epoch := r.recovery(), recovery.NewEpoch()
	stale := func(when string) {
		t.Helper()
		_, err := old.beginMove("split", declare(orders()), nil, op.GetGroups()[0].GetChange())
		wantRestored(t, "beginning the operation "+when, err)
		_, err = old.freeze(op)
		wantRestored(t, "freezing "+when, err)
		_, err = old.move(op, "")
		wantRestored(t, "moving "+when, err)
		wantRestored(t, "activating "+when, old.activate(op))
		wantRestored(t, "aborting "+when, old.abort(op))
		wantRestored(t, "acknowledging "+when, old.ack("orders", busy))
		pos := busy.GetGrant().GetRecords()[0].GetPosition()
		wantRestored(t, "a timer "+when, old.timer("orders", busy.GetGrant().GetGrantId(), pos, "ship", "ship", "late", time.Hour))
		wantRestored(t, "a step "+when, old.step("orders", busy.GetGrant().GetGrantId(), pos, "ship", "late"))
	}
	old.must(storage.Isolate(t.Context(), epoch))
	stale("while the Cell is isolated")
	report, err := storage.Inspect(t.Context())
	old.must(err)
	if len(report.Problems) != 0 {
		t.Fatal("a handover that was running is a problem:", report.Problems)
	}
	old.must(storage.Resume(t.Context(), approve(report)))
	stale("after the restore")

	e := &handoverCell{&emissionCell{Cell: r.open().Cell, t: t}}
	e.read()
	former := &handoverCell{&emissionCell{Cell: e.Cell, t: t, epoch: old.epoch, state: old.state}}
	_, err = former.freeze(op)
	e.want("a stage of the former epoch", err, code(connect.CodeAborted))
	// No grant of the former epoch counts, so there is nothing to wait for.
	if out, err := e.freeze(op); err != nil || out.GetStage() != v.EmissionOperation_STAGE_FROZEN {
		t.Fatal(out, err)
	}
	e.moved(op)
	e.must(e.activate(op))
	w := newWriter(t, e.Cell)
	for name, g := range map[string]*v.GroupContract{"orders": left, "mails": right} {
		e.must(e.start(name, g))
		if d := e.pull(name, g); d != nil {
			t.Fatal("the handover resumed", name, "which the restore had paused:", d)
		}
		w.resume(name)
		e.wantHandled(name, g, map[string]string{"a": "1"})
	}
}
