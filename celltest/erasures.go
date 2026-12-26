package celltest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// runErasures checks how a Cell orders the erasure of a stream with everything
// that depends on its events.
func runErasures(t *testing.T, open func(*testing.T) urdr.Cell) {
	for name, check := range map[string]func(*testing.T, *erasureCell){
		"plain":        checkErasurePlain,
		"targets":      checkErasureTargets,
		"participants": checkErasureParticipants,
		"abort":        checkErasureAbort,
		"unfinished":   checkErasureUnfinished,
		"registration": checkErasureRegistration,
		"neighbors":    checkErasureNeighbors,
		"outside":      checkErasureOutside,
		"rebuild":      checkErasureRebuild,
		"void":         checkErasureVoid,
		"retired":      checkErasureRetired,
		"readers":      checkErasureReaders,
		"race":         checkErasureRace,
		"timers":       checkErasureTimers,
		"rows":         checkErasureRows,
		"reactions":    checkErasureReactions,
		"sends":        checkErasureSends,
		"timer_race":   checkErasureTimerRace,
	} {
		t.Run(name, func(t *testing.T) {
			c := open(t)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			e := &erasureCell{&viewCell{emissionCell: &emissionCell{Cell: c, t: t}, contracts: map[string]string{}}}
			e.read()
			e.extend(declare(orders()))
			check(t, e)
		})
	}
}

type erasureCell struct{ *viewCell }

func (e *erasureCell) beginErasure(op, id string, edit ...func(*v.BeginErasureRequest)) (*v.StreamErasure, error) {
	r := v.BeginErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, StreamType: "order", StreamId: id, Actor: operator}.Build()
	for _, f := range edit {
		f(r)
	}
	out, err := e.BeginErasure(e.t.Context(), r)
	return out.GetErasure(), err
}

func (e *erasureCell) mustBeginErasure(op, id string, edit ...func(*v.BeginErasureRequest)) *v.StreamErasure {
	e.t.Helper()
	out, err := e.beginErasure(op, id, edit...)
	if err != nil || out.GetStage() != v.StreamErasure_STAGE_PREPARING || out.GetStreamId() != id {
		e.t.Fatal(out, err)
	}
	return out
}

func (e *erasureCell) ready(op, view string, rebuild bool) error {
	_, err := e.ReadyErasure(e.t.Context(), v.ReadyErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, View: view, Rebuild: rebuild}.Build())
	return err
}

func (e *erasureCell) decide(op string) error {
	out, err := e.DecideErasure(e.t.Context(), v.DecideErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, Actor: operator}.Build())
	if err == nil && out.GetErasure().GetStage() != v.StreamErasure_STAGE_DECIDED && out.GetErasure().GetStage() != v.StreamErasure_STAGE_ERASED {
		e.t.Error("decided as", out)
	}
	return err
}

// after works until fn is not draining any more. A failure is retried later, and
// a pull that only finds erased events goes on without a grant.
func (e *erasureCell) after(work func(), fn func() error) {
	e.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		work()
		if err := fn(); err == nil {
			return
		} else if !emission.IsDraining(err) || time.Now().After(deadline) {
			e.t.Fatal(err)
		}
	}
}

func (e *erasureCell) confirm(op, view string) error {
	_, err := e.ConfirmErasure(e.t.Context(), v.ConfirmErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, View: view}.Build())
	return err
}

func (e *erasureCell) finish(op string) error {
	out, err := e.FinishErasure(e.t.Context(), v.FinishErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, Actor: operator}.Build())
	if err == nil && (out.GetErasure().GetStage() != v.StreamErasure_STAGE_ERASED || !out.GetErasure().GetCellErased()) {
		e.t.Error("finished as", out)
	}
	return err
}

func (e *erasureCell) abortErasure(op string) error {
	_, err := e.AbortErasure(e.t.Context(), v.AbortErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, Actor: operator}.Build())
	return err
}

func (e *erasureCell) release(op string) error {
	_, err := e.ReleaseErasure(e.t.Context(), v.ReleaseErasureRequest_builder{SourceEpoch: e.epoch, OperationId: op, Actor: operator}.Build())
	return err
}

func (e *erasureCell) deleteStream(id string, ignored ...string) error {
	_, err := e.DeleteStream(e.t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: id, IgnoredSubscribers: ignored}.Build())
	return err
}

func (e *erasureCell) running() (ids []string) {
	e.t.Helper()
	out, err := e.ListErasures(e.t.Context(), &v.ListErasuresRequest{})
	e.must(err)
	for _, op := range out.GetErasures() {
		ids = append(ids, op.GetOperationId())
	}
	return ids
}

// shows compares the erasures among the running operations, as "ID stage", with
// want. They hold nothing else that runs.
func (e *erasureCell) shows(when string, want ...string) {
	e.t.Helper()
	out, err := e.ReadOperations(e.t.Context(), &v.ReadOperationsRequest{})
	if err != nil || out.HasChange() || out.HasViewSwitch() || len(out.GetOmissions()) > 0 {
		e.t.Fatalf("%s there runs %v, %v", when, out, err)
	}
	var got []string
	for _, op := range out.GetErasures() {
		got = append(got, op.GetOperationId()+" "+emission.StageName(emission.ErasureStage(op)))
		if age := time.Since(op.GetBegunAt().AsTime()); age < -time.Minute || age > time.Minute {
			e.t.Errorf("%s the erasure %q has begun at %v", when, op.GetOperationId(), op.GetBegunAt().AsTime())
		}
	}
	if !slices.Equal(got, want) {
		e.t.Errorf("%s there runs %q, want %q", when, got, want)
	}
}

func (e *erasureCell) length(id string) uint64 {
	e.t.Helper()
	out, err := e.ReadHistory(e.t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: id}.Build())
	if err != nil || min(out.GetThroughVersion(), 1) > uint64(len(out.GetRecords())) {
		e.t.Fatal(out, err)
	}
	return out.GetThroughVersion()
}

func (e *erasureCell) wantGone(id string, positions ...string) {
	e.t.Helper()
	if n := e.length(id); n != 0 {
		e.t.Errorf("%d events of %s are left", n, id)
	}
	for _, pos := range positions {
		_, err := e.ReadEvent(e.t.Context(), v.ReadEventRequest_builder{Position: pos}.Build())
		e.want("an event of the erased stream", err, code(connect.CodeNotFound))
	}
	e.want("a command on "+id, e.commit(e.order(orders(), id, 0, placed)), cellatomic.IsDeleted)
}

// checkErasureRows erases a stream that a list has. Its row goes with the
// decision, and none that somebody has made before gets in after it.
func checkErasureRows(t *testing.T, e *erasureCell) {
	e.extend(listed("1"))
	e.must(e.put("a", 0, orderRow(0, "x@a", "a/1")))
	e.must(e.put("b", 0, orderRow(0, "x@a", "b/1")))
	e.must(e.placeAs(listed(), "c", 0))
	e.mustBeginErasure("one", "a")
	e.mustBeginErasure("two", "c")
	e.wantList("1", []string{"a/1", "b/1"}, "c=1")
	e.must(e.decide("one"))
	e.must(e.decide("two"))
	e.wantList("1", []string{"b/1"}, "c=0")
	if _, err := e.storeRows("1", nil, "a=1", "b=1", "c=1"); err != nil {
		t.Fatal(err)
	}
	e.wantList("1", []string{"b/1"})
	e.must(e.finish("one"))
	e.must(e.finish("two"))
	e.wantList("1", []string{"b/1"})
}

func checkErasureTargets(t *testing.T, e *erasureCell) {
	e.mustBeginErasure("one", "line-1")
	e.mustBeginErasure("two", "1", func(r *v.BeginErasureRequest) { r.SetStreamType("order-line") })
	e.mustBeginErasure("three", "1", func(r *v.BeginErasureRequest) { r.SetStreamType("order%2Dline") })
	for name, op := range map[string]string{
		"order-line-1": "one", "order%2Dline-1": "two", "order%252Dline-1": "three",
	} {
		page, _, err := cellstate.Requests(t.Context(), e, cellstate.RequestFilter{Name: name})
		if err != nil || len(page) != 1 || page[0].Operation != op {
			t.Errorf("history of %q: %v, %v, want only %q", name, page, err, op)
		}
	}
}

// checkErasurePlain erases a stream that no tracked View applies.
func checkErasurePlain(t *testing.T, e *erasureCell) {
	r := e.shipping("mail", "placed", "paid")
	first := e.order(orders(), "a", 0, placed, paid)
	out, err := e.CommitDecision(t.Context(), first)
	e.must(err)
	pair := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(orders(), "b", 0, placed), e.order(orders(), "a", 2, paid)}}.Build()
	pair.GetDecisions()[1].SetCommandId(pair.GetDecisions()[0].GetCommandId())
	_, err = e.CommitAtomic(t.Context(), pair)
	e.must(err)

	op := e.mustBeginErasure("one", "a")
	if len(op.GetParticipants()) != 0 || !slices.Equal(e.running(), []string{"one"}) {
		t.Error(op, e.running())
	}
	e.mustBeginErasure("one", "a")
	e.shows("after the beginning", "one preparing")
	e.want("the ID for another stream", second(e.beginErasure("one", "b")), refused)
	e.want("another erasure of the stream", second(e.beginErasure("two", "a")), refused)
	e.want("another epoch", second(e.beginErasure("two", "b", func(r *v.BeginErasureRequest) { r.SetSourceEpoch("other") })), emission.IsChanged)
	e.want("a command on the stream", e.commit(e.order(orders(), "a", 3, paid)), emission.IsClosed)
	late := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(orders(), "b", 1, placed), e.order(orders(), "a", 3)}}.Build()
	late.GetDecisions()[1].SetCommandId(late.GetDecisions()[0].GetCommandId())
	e.want("a pair with the stream", second(e.CommitAtomic(t.Context(), late)), emission.IsClosed)
	e.want("a deletion beside the erasure", e.deleteStream("a", "mail"), refused)
	if again, err := e.CommitDecision(t.Context(), first); err != nil || !again.GetReplayed() || e.length("a") != 3 {
		t.Error("reads do not go on:", again, err)
	}
	e.must(e.commit(e.order(orders(), "b", 1, paid)))
	e.want("a finish before the decision", e.finish("one"), refused)
	e.want("a decision before the work is done", e.decide("one"), emission.IsDraining)
	e.drain(r)
	e.must(e.decide("one"))
	e.must(e.decide("one"))
	e.shows("after the decision", "one decided")
	e.want("an abort after the decision", e.abortErasure("one"), refused)
	e.want("a release after the decision", e.release("one"), refused)
	e.want("a command after the decision", e.commit(e.order(orders(), "a", 3, paid)), cellatomic.IsDeleted)
	e.want("the first command again", second(e.CommitDecision(t.Context(), first)), cellatomic.IsDeleted)
	e.want("the pair again", second(e.CommitAtomic(t.Context(), pair)), cellatomic.IsDeleted)
	e.want("the progress of its events", second(e.Passed(t.Context(), v.PassedRequest_builder{Subscriber: "mail", Token: out.GetToken()}.Build())), cellatomic.IsDeleted)
	if n := e.length("a"); n != 3 {
		t.Errorf("the participants can read %d events of the stream, want 3", n)
	}
	e.must(e.finish("one"))
	e.must(e.finish("one"))
	e.must(e.decide("one"))
	e.wantGone("a")
	if e.length("b") != 2 || len(e.running()) != 0 {
		t.Error("the other stream or the list of erasures is wrong:", e.length("b"), e.running())
	}
	if again, err := e.beginErasure("one", "a"); err != nil || again.GetStage() != v.StreamErasure_STAGE_ERASED {
		t.Error("the ID began again:", again, err)
	}
	e.shows("after the end")
	history(t, e, "one", "stream_erasure order-a preparing", "stream_erasure order-a decided", "stream_erasure order-a erased")
	e.want("an operation that never was", e.decide("none"), code(connect.CodeNotFound))

	// A stream without events keeps its ID too.
	e.mustBeginErasure("never", "never")
	e.want("a first command", e.commit(e.order(orders(), "never", 0, placed)), emission.IsClosed)
	e.must(e.decide("never"))
	e.must(e.finish("never"))
	e.wantGone("never")
	// And one that is deleted can still be erased from the Views.
	e.must(e.deleteStream("b", "mail"))
	op, err = e.beginErasure("gone", "b")
	if err != nil || op.GetStage() != v.StreamErasure_STAGE_PREPARING {
		t.Fatal(op, err)
	}
	e.must(e.abortErasure("gone"))
	e.must(e.release("gone"))
	e.wantGone("b")
}

// checkErasureSends erases a stream while an Action that the erasure may miss
// sends for its events. The erasure waits for the outcome of what is under way,
// and once it is decided nobody sends for them any more.
func checkErasureSends(t *testing.T, e *erasureCell) {
	h := &handoverCell{emissionCell: e.emissionCell}
	g := action(1, on("send", "paid"))
	e.must(h.start("orders", g))
	d, r := h.event(g, "a")
	record := func(what string, r *v.RecordEffectRequest, want func(error) bool) {
		t.Helper()
		_, err := e.RecordEffect(t.Context(), r)
		if want == nil {
			e.must(err)
		} else {
			e.want(what, err, want)
		}
	}
	record("", r, nil)
	e.mustBeginErasure("one", "a", func(r *v.BeginErasureRequest) { r.SetIgnoredSubscribers([]string{"orders"}) })
	e.want("a decision with a send under way", e.decide("one"), emission.IsDraining)
	answered := proto.CloneOf(r)
	answered.SetAfter(1)
	answered.SetDecision(decided(r.GetSend()))
	record("", answered, nil)
	e.must(e.decide("one"))
	late := proto.CloneOf(r)
	late.GetSend().SetName("late")
	late.GetSend().GetResend().SetCommandId(strings.TrimPrefix(cellstate.EffectKey(late.GetSend()), cellstate.EffectPrefix))
	record("a send after the decision", late, refused)
	e.must(h.ack("orders", d))
	e.must(e.finish("one"))
	e.wantGone("a")
}

// checkErasureParticipants waits for every View with any of its generations.
func checkErasureParticipants(t *testing.T, e *erasureCell) {
	e.dependents()
	e.must(e.start("other@v1", generation("three", "paid"), false))
	e.must(e.start("cart@v1", v.GroupContract_builder{View: true, Batch: true, Generation: "four", Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "shop.v1.CartEvent", Cases: []string{"created"}}.Build()}}.Build(), false))
	e.must(e.commitAt("a", placed, paid))
	op := e.mustSwitch("s1", "list@v1", "list@v2", false)
	e.want("an erasure during a switch", second(e.beginErasure("one", "a")), emission.IsClosed)
	e.must(e.commitAt("a", paid)) // The refusal has closed nothing.
	e.must(e.abortView(op))
	e.read()
	_, err := e.RetireView(t.Context(), v.RetireViewRequest_builder{SourceEpoch: e.epoch, View: "list", Subscriber: "list@v2"}.Build())
	e.must(err)

	began := e.mustBeginErasure("one", "a")
	var views []string
	for _, p := range began.GetParticipants() {
		views = append(views, p.GetView()+":"+strings.Join(p.GetGenerations(), "+"))
	}
	if want := []string{"list:list@v1+list@v2", "other:other@v1"}; !slices.Equal(views, want) {
		t.Errorf("the participants are %q, want %q", views, want)
	}
	e.want("a switch during the erasure", second(e.beginSwitch("s2", "list@v1", "list@v2", false)), func(err error) bool { return err != nil })
	e.want("a rebuild during the erasure", second(e.beginSwitch("s2", "list@v1", "list@v3", true)), emission.IsClosed)
	e.want("an end of a generation", second(e.RetireView(t.Context(), v.RetireViewRequest_builder{SourceEpoch: e.epoch, View: "other", Subscriber: "other@v0"}.Build())), code(connect.CodeNotFound))
	for _, name := range []string{"list@v1", "other@v1", "cart@v1", "mail", "stock"} {
		e.work(name)
	}
	e.want("a decision without the applications", e.decide("one"), emission.IsDraining)
	e.must(e.ready("one", "list", false))
	e.must(e.ready("one", "list", false))
	e.want("a View that takes no part", e.ready("one", "cart", false), refused)
	e.want("a decision without one application", e.decide("one"), emission.IsDraining)
	e.want("an erasure that was not decided", e.confirm("one", "list"), refused)
	e.must(e.ready("one", "other", false))
	e.must(e.decide("one"))
	e.must(e.confirm("one", "list"))
	e.must(e.confirm("one", "list"))
	e.want("a finish before all participants", e.finish("one"), emission.IsDraining)
	e.must(e.confirm("one", "other"))
	e.must(e.finish("one"))
	e.must(e.confirm("one", "other"))
	e.wantGone("a")
	if s := e.wantServing("list@v1"); len(s.GetErasures()) != 0 {
		t.Error("the View is still in the erasure:", s)
	}
	e.must(e.start("list@v3", generation("five", "placed", "paid"), false))
	e.must(e.abortView(e.mustSwitch("s3", "list@v1", "list@v3", false)))
	e.must(e.commitAt("b", placed))
	e.want("a deletion past the Views", e.deleteStream("b", "list@v1", "list@v2", "list@v3", "other@v1", "mail", "stock"), refused)
}

// commitAt appends to a stream at whatever version it has.
func (e *erasureCell) commitAt(id string, numbers ...int32) error {
	e.t.Helper()
	e.read()
	return e.commit(e.order(orders(), id, e.length(id), numbers...))
}

func checkErasureAbort(t *testing.T, e *erasureCell) {
	e.dependents()
	e.must(e.commitAt("a", placed))
	e.mustBeginErasure("one", "a")
	e.must(e.ready("one", "list", false))
	e.want("a release before the abort", e.release("one"), refused)
	e.must(e.abortErasure("one"))
	e.must(e.abortErasure("one"))
	e.shows("after the abort", "one aborting")
	for _, name := range []string{"list@v1", "list@v2", "mail", "stock"} {
		e.wantWork(name, 1)
	}
	e.want("a decision after the abort", e.decide("one"), refused)
	e.want("a command before the release", e.commitAt("a", paid), emission.IsClosed)
	e.want("another erasure before the release", second(e.beginErasure("two", "a")), refused)
	e.must(e.release("one"))
	e.must(e.release("one"))
	e.must(e.abortErasure("one"))
	e.shows("after the release")
	history(t, e, "one", "stream_erasure order-a preparing", "stream_erasure order-a aborting", "stream_erasure order-a aborted")
	e.want("a decision after the release", e.decide("one"), refused)
	if again, err := e.beginErasure("one", "a"); err != nil || again.GetStage() != v.StreamErasure_STAGE_ABORTED {
		t.Error("the ID began again:", again, err)
	}
	e.must(e.commitAt("a", paid))
	e.must(e.abortView(e.mustSwitch("s1", "list@v1", "list@v2", false)))
	e.want("the ID of a switch", second(e.beginErasure("s1", "a")), refused)
	e.want("the ID of an erasure for a switch", second(e.beginSwitch("one", "list@v1", "list@v2", false)), refused)
	e.mustBeginErasure("two", "a")
	e.want("an end after another began", e.decide("one"), refused)
	e.must(e.release("one"))
	e.want("a command that the second one closed", e.commitAt("a", paid), emission.IsClosed)
}

// checkErasureUnfinished names what is not done, and lets an operator give up
// only what is optional.
func checkErasureUnfinished(t *testing.T, e *erasureCell) {
	required := e.shipping("ship", "placed")
	e.extend(declare(orders(), required))
	e.shipping("mail", "placed")
	e.must(e.commitAt("a", placed))
	ignore := func(names ...string) func(*v.BeginErasureRequest) {
		return func(r *v.BeginErasureRequest) { r.SetIgnoredSubscribers(names) }
	}
	e.want("an erasure without required processing", second(e.beginErasure("one", "a", ignore("ship"))), refused)
	e.must(e.commitAt("a", paid))

	// It could not start during the erasure, so nobody would ever be done.
	e.want("an erasure that waits for a subscriber without a start", second(e.beginErasure("one", "a", func(r *v.BeginErasureRequest) { r.SetSubscribers([]string{"new", "ship"}) })), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "new") && !strings.Contains(err.Error(), "ship")
	})
	e.must(e.commitAt("a", paid)) // The refusal has closed nothing.
	e.mustBeginErasure("one", "a", ignore("mail", "new"), func(r *v.BeginErasureRequest) { r.SetSubscribers([]string{"new", "ship"}) })
	e.want("a decision", e.decide("one"), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "ship") && !strings.Contains(err.Error(), "mail")
	})
	e.must(e.abortErasure("one"))
	e.must(e.release("one"))

	// A parked stream counts, although its lane went on.
	out, err := e.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "ship", ContractId: required.GetContractId(), MaxParked: 4}.Build())
	e.must(err)
	pos := out.GetGrant().GetRecords()[0].GetPosition()
	_, err = e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "ship", GrantId: out.GetGrant().GetGrantId(), MaxRetries: new(uint32(9)),
		Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: pos, Error: "broken"}.Build()}}.Build())
	e.must(err)
	e.mustBeginErasure("two", "a", ignore("mail"))
	e.want("a decision with a parked stream", e.decide("two"), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "ship")
	})
	e.after(func() { e.drain(required) }, func() error { return e.decide("two") })
	e.must(e.finish("two"))
	e.wantGone("a", pos)
}

// checkErasureRegistration keeps every reader out that would still get the
// stream. The others can start.
func checkErasureRegistration(_ *testing.T, e *erasureCell) {
	e.must(e.start("list@v1", generation("one", "placed"), false))
	e.must(e.commitAt("a", placed))
	e.mustBeginErasure("one", "a")
	during := func(when string) {
		e.t.Helper()
		e.want("another generation "+when, e.start("list@v2", generation("two", "placed"), false), emission.IsClosed)
		e.want("another View "+when, e.start("other@v1", generation("three", "placed"), false), emission.IsClosed)
		e.want("an Action "+when, e.start("mail", waiter("mail", false, "placed"), false), emission.IsClosed)
		_, err := e.StartSubscriber(e.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "plain"}.Build())
		e.want("a group "+when, err, emission.IsClosed)
		e.must(e.start("list@v1", generation("one", "placed"), false))
	}
	during("before the decision")
	cart := v.GroupContract_builder{View: true, Batch: true, Generation: "four", Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "shop.v1.CartEvent", Cases: []string{"created"}}.Build()}}.Build()
	e.must(e.start("cart@v1", cart, false))
	_, err := e.StartSubscriber(e.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "tail", FromNow: new(true)}.Build())
	e.must(err)
	e.work("list@v1")
	e.work("cart@v1") // It has no event of the stream, but passes it.
	e.must(e.ready("one", "list", false))
	e.must(e.decide("one"))
	during("after the decision")
	e.must(e.confirm("one", "list"))
	during("before the end")
	e.must(e.finish("one"))
	e.must(e.start("list@v2", generation("two", "placed"), false))
	e.wantWork("list@v2", 0)
	e.must(e.start("other@v1", generation("three", "placed"), false))
	e.wantWork("other@v1", 0)
}

// checkErasureNeighbors lets erasures of streams on one shard run beside each
// other and beside a deletion.
func checkErasureNeighbors(t *testing.T, e *erasureCell) {
	var ids []string
	for i := 0; len(ids) < 4; i++ {
		id := fmt.Sprint("n", i)
		if store.Shard(store.StreamRef{Type: "order", ID: id}, e.Shards()) == 0 {
			ids = append(ids, id)
		}
	}
	for _, id := range ids {
		for range 40 { // More than one page of a sweep.
			e.must(e.commit(e.order(orders(), id, e.length(id), placed)))
		}
	}
	a, b, c, d := ids[0], ids[1], ids[2], ids[3]
	e.mustBeginErasure("a", a)
	e.mustBeginErasure("b", b)
	if got := e.running(); !slices.Equal(got, []string{"a", "b"}) {
		t.Error("running:", got)
	}
	e.must(e.decide("a"))
	e.must(e.deleteStream(c))
	e.wantGone(c)
	e.must(e.decide("b"))
	e.must(e.finish("b"))
	e.wantGone(b)
	if e.length(a) != 40 || e.length(d) != 40 {
		t.Error("another stream lost events:", e.length(a), e.length(d))
	}
	e.want("a deletion of a stream that is decided", e.deleteStream(a), refused)
	e.must(e.finish("a"))
	e.wantGone(a)
	e.must(e.commit(e.order(orders(), d, 40, paid)))
	// A subscriber that starts later gets the rest.
	e.drain(e.shipping("late", "placed"))
	e.mustBeginErasure("d", d)
	e.must(e.decide("d"))
	e.must(e.finish("d"))
}

// checkErasureOutside does not let anybody erase without the record outside
// once somebody relies on it.
func checkErasureOutside(t *testing.T, e *erasureCell) {
	outside := func(r *v.BeginErasureRequest) { r.SetRecordedOutside(true) }
	e.must(e.commitAt("a", placed))
	e.must(e.commitAt("b", placed))
	e.mustBeginErasure("one", "a", outside)
	e.want("the same operation without a record", second(e.beginErasure("one", "a")), refused)
	e.want("another operation without a record", second(e.beginErasure("two", "b")), refused)
	e.want("a deletion without a record", e.deleteStream("b"), refused)
	e.must(e.decide("one"))
	e.must(e.finish("one"))
	e.want("a deletion after it", e.deleteStream("b"), refused)
	out, err := e.ListErasures(t.Context(), &v.ListErasuresRequest{})
	if err != nil || !out.GetRecordedOutside() || out.GetSourceEpoch() != e.epoch {
		t.Error(out, err)
	}
	e.mustBeginErasure("two", "b", outside)
}

// checkErasureRebuild erases from a View whose tables are of no use without the
// stream. An Action of another stream depends on it.
func checkErasureRebuild(t *testing.T, e *erasureCell) {
	e.dependents()
	e.must(e.commitAt("a", placed))
	e.must(e.commitAt("b", placed))
	e.mustBeginErasure("one", "a")
	e.mustBeginErasure("two", "c")
	e.must(e.ready("one", "list", true))
	e.must(e.ready("one", "list", true))
	e.shows("while one closes events", "one preparing", "two preparing")
	e.want("another way to erase", e.ready("one", "list", false), refused)
	e.want("a second operation that closes events", e.ready("two", "list", true), emission.IsClosed)
	e.want("an event that needs the public generation", e.commitAt("b", placed), emission.IsClosed)
	e.must(e.commitAt("b", paid))
	for _, name := range []string{"list@v1", "list@v2", "stock"} {
		e.work(name)
	}
	// The stream a is done, and b still needs the generation.
	pulled := e.pull("mail").GetGrant()
	i := slices.IndexFunc(pulled.GetRecords(), func(r *v.ClusterRecord) bool {
		return r.GetStreamId() == "b" && r.GetEvent().GetEventCase() == "placed"
	})
	if i >= 0 {
		_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: pulled.GetGrantId(), MaxRetries: new(uint32(0)),
			Park: []*v.ParkedEvent{v.ParkedEvent_builder{Position: pulled.GetRecords()[i].GetPosition(), Error: "list", Waiting: true}.Build()}}.Build())
		e.must(err)
	} else {
		_, err := e.Ack(t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: pulled.GetGrantId()}.Build())
		e.must(err)
	}
	e.want("a decision while another stream needs the View", e.decide("one"), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "mail")
	})
	e.want("an event that needs it, still", e.commitAt("b", placed), emission.IsClosed)
	e.after(func() { e.work("mail") }, func() error { return e.decide("one") })
	// Later events can come. They wait for the next generation.
	e.must(e.commitAt("b", placed))
	e.wantWork("list@v1", 0)
	e.wantWork("list@v2", 0)
	if s := e.wantServing("list@v1"); !slices.Equal(s.GetVoid(), []string{"list@v1", "list@v2"}) {
		t.Error(s)
	}
	e.must(e.start("list@v1", generation("one", "placed", "paid"), false))
	e.must(e.confirm("one", "list"))
	e.must(e.finish("one"))
	e.must(e.abortErasure("two"))
	e.must(e.release("two"))
	e.wantGone("a")

	e.must(e.start("list@v3", generation("three", "placed", "paid"), false))
	e.want("a switch from a void generation", second(e.beginSwitch("s1", "list@v1", "list@v3", false)), refused)
	e.want("a switch to a void generation", second(e.beginSwitch("s1", "list@v1", "list@v2", true)), refused)
	op := e.mustSwitch("s2", "list@v1", "list@v3", true)
	e.after(func() { e.work("list@v3") }, func() error { return e.prepare(op) })
	e.must(e.activateView(op))
	e.wantServing("list@v3")
	e.work("mail")
	e.must(e.commitAt("b", placed))
	e.wantWork("list@v3", 1)
	e.wantWork("mail", 1)

	// An abort opens the events again.
	e.must(e.commitAt("d", placed))
	e.mustBeginErasure("three", "d")
	e.must(e.ready("three", "list", true))
	e.want("an event that the erasure closed", e.commitAt("b", placed), emission.IsClosed)
	e.must(e.abortErasure("three"))
	e.must(e.release("three"))
	e.must(e.commitAt("b", placed))
	if s := e.wantServing("list@v3"); slices.Contains(s.GetVoid(), "list@v3") {
		t.Error(s)
	}
}

// checkErasureVoid erases again before the rebuild. Nobody can handle the events
// that need the View then, so the operation neither closes them nor waits.
func checkErasureVoid(_ *testing.T, e *erasureCell) {
	e.dependents()
	for _, id := range []string{"a", "b", "c"} {
		e.must(e.commitAt(id, placed))
	}
	readers := func() {
		for _, name := range []string{"list@v1", "list@v2", "stock"} {
			e.work(name)
		}
	}
	e.mustBeginErasure("one", "a")
	e.must(e.ready("one", "list", true))
	e.after(func() { readers(); e.work("mail") }, func() error { return e.decide("one") })
	e.must(e.confirm("one", "list"))
	e.must(e.finish("one"))

	e.must(e.commitAt("b", placed)) // The Action waits for the rebuild with it.
	e.mustBeginErasure("two", "c")
	e.must(e.ready("two", "list", true))
	e.must(e.commitAt("b", placed))
	e.after(func() { e.work("stock") }, func() error { return e.decide("two") })
	e.must(e.commitAt("b", placed))
	e.must(e.confirm("two", "list"))
	e.must(e.finish("two"))
	e.wantGone("c")

	// An event of the stream itself is not taken away from the Action.
	e.must(e.commitAt("d", placed))
	e.mustBeginErasure("three", "d")
	e.must(e.ready("three", "list", true))
	e.work("stock")
	e.want("a decision while the Action needs the stream", e.decide("three"), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "mail") && strings.Contains(err.Error(), "rebuild")
	})
	e.must(e.abortErasure("three"))
	e.must(e.release("three"))

	e.must(e.start("list@v3", generation("three", "placed", "paid"), false))
	e.must(e.abortView(e.mustSwitch("s1", "list@v1", "list@v3", true)))
	e.wantWork("list@v1", 0) // An abort does not make it useful again.
	op := e.mustSwitch("s2", "list@v1", "list@v3", true)
	e.after(func() { e.work("list@v3") }, func() error { return e.prepare(op) })
	e.must(e.activateView(op))
	e.wantWork("mail", 4)
	e.mustBeginErasure("four", "d")
	e.must(e.ready("four", "list", false))
	e.after(func() { e.work("list@v3"); e.work("stock"); e.work("mail") }, func() error { return e.decide("four") })
}

// checkErasureRetired does not wait for a generation that gets no more events,
// also if its View does not apply the stream.
func checkErasureRetired(t *testing.T, e *erasureCell) {
	for _, name := range []string{"cart@v1", "cart@v2"} {
		e.must(e.start(name, v.GroupContract_builder{View: true, Batch: true, Generation: name, Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{StreamType: "cart", EventUnion: "shop.v1.CartEvent", Cases: []string{"created"}}.Build()}}.Build(), false))
	}
	_, err := e.RetireView(t.Context(), v.RetireViewRequest_builder{SourceEpoch: e.epoch, View: "cart", Subscriber: "cart@v2"}.Build())
	e.must(err)
	e.must(e.commitAt("a", placed))
	e.mustBeginErasure("one", "a")
	e.want("a decision before the other generation is done", e.decide("one"), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), "cart@v1") && !strings.Contains(err.Error(), "cart@v2")
	})
	e.work("cart@v1")
	e.must(e.decide("one"))
	e.must(e.finish("one"))

	// Neither does it wait for one that an erasure has made useless.
	e.mustBeginErasure("two", "x", func(r *v.BeginErasureRequest) { r.SetStreamType("cart") })
	e.must(e.ready("two", "cart", true))
	e.must(e.decide("two"))
	e.must(e.confirm("two", "cart"))
	e.must(e.finish("two"))
	e.must(e.commitAt("b", placed))
	e.mustBeginErasure("three", "b")
	e.must(e.decide("three"))
	e.must(e.finish("three"))
}

// checkErasureReaders reads the log between the decision and the end. The events
// are still there, but only those that finish the erasure may see them.
func checkErasureReaders(t *testing.T, e *erasureCell) {
	ctx := t.Context()
	var ids []string // All on one shard, so that a page has to go past them.
	for i := 0; len(ids) < 3; i++ {
		if id := fmt.Sprint("n", i); store.Shard(store.StreamRef{Type: "order", ID: id}, e.Shards()) == 0 {
			ids = append(ids, id)
		}
	}
	kept, a, b := ids[0], ids[1], ids[2]
	for _, id := range []string{kept, a, a, kept, b, a} {
		e.must(e.commitAt(id, placed))
	}
	log, err := logposition.Parse(e.PositionInfo())
	e.must(err)
	at := map[string][]string{}
	for _, id := range ids {
		out, err := e.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "order", StreamId: id}.Build())
		e.must(err)
		for _, r := range out.GetRecords() {
			at[id] = append(at[id], r.GetPosition())
		}
	}
	replay := func(operator bool, limit uint32) (seen []string) {
		t.Helper()
		cuts, err := e.CaptureReplay(ctx, &v.CaptureReplayRequest{})
		e.must(err)
		if len(cuts.GetCuts()) != 1 || cuts.GetCuts()[0].GetEndPosition() != at[a][2] {
			t.Fatal("the log ends elsewhere:", cuts)
		}
		for after := ""; ; {
			r := v.ReadReplayRequest_builder{Source: cuts.GetCuts()[0].GetSource(), AfterPosition: after, EndPosition: at[a][2], Limit: limit}.Build()
			var page *v.ReadReplayResponse
			if operator {
				out, latest := e.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: r}.Build())
				page, err = out.GetPage(), latest
			} else {
				page, err = e.ReadReplay(ctx, r)
			}
			e.must(err)
			next, err := celltail.Next(log, after, at[a][2], page)
			e.must(err)
			for _, rec := range page.GetRecords() {
				seen = append(seen, rec.GetStreamId())
			}
			if after = next; page.GetDone() {
				return seen
			}
		}
	}
	reads := func(when string, want ...string) {
		t.Helper()
		for _, operator := range []bool{false, true} {
			for _, limit := range []uint32{0, 1, 2} {
				if got := replay(operator, limit); !slices.Equal(got, want) {
					t.Errorf("%s a replay (operator %t, limit %d) has %q, want %q", when, operator, limit, got, want)
				}
			}
			// A tail goes on from a position in the erased stream.
			tail := celltail.New(e, operator, nil)
			_, err := tail.Open(ctx, log.Cursor(map[int]string{0: at[a][0]}), 0)
			e.must(err)
			var got []string
			follow, stop := context.WithCancel(ctx)
			err = tail.Follow(follow, func(r store.Record, _ string) error {
				if got = append(got, r.Stream.ID); r.Position == at[kept][1] {
					stop()
				}
				return nil
			})
			stop()
			if !errors.Is(err, context.Canceled) || len(got) == 0 || slices.Contains(got, a) != slices.Contains(want, a) {
				t.Errorf("%s a tail (operator %t) has %q, %v", when, operator, got, err)
			}
		}
		latest, err := e.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 2}.Build())
		e.must(err)
		var last []string
		for _, r := range latest.GetRecords() {
			last = append(last, r.GetStreamId())
		}
		if !slices.Equal(last, want[len(want)-2:]) || latest.GetCuts()[0].GetEndPosition() != at[a][2] {
			t.Errorf("%s the latest events are of %q up to %v, want %q", when, last, latest.GetCuts(), want[len(want)-2:])
		}
		activity, err := e.ReadActivity(ctx, v.ReadActivityRequest_builder{SinceMicros: time.Now().Add(-time.Hour).UnixMicro(), BucketNanos: int64(2 * time.Hour), Limit: 100}.Build())
		e.must(err)
		if n := activity.GetCounts()[0].GetCount(); int(n) != len(want) || activity.GetTotalEvents() != 6 {
			t.Errorf("%s the activity is %v, want %d events and a total of 6", when, activity, len(want))
		}
		_, err = e.ReadEvent(ctx, v.ReadEventRequest_builder{Position: at[a][0]}.Build())
		if gone := connect.CodeOf(err) == connect.CodeNotFound; gone == slices.Contains(want, a) {
			t.Errorf("%s one event of the stream: %v", when, err)
		}
	}
	e.mustBeginErasure("one", a)
	reads("before the decision", kept, a, a, kept, b, a)
	e.must(e.decide("one"))
	reads("after the decision", kept, kept, b)
	if n := e.length(a); n != 3 {
		t.Errorf("those that finish the erasure can read %d events, want 3", n)
	}
	e.mustBeginErasure("two", b)
	e.must(e.decide("two"))
	reads("after both decisions", kept, kept)
	e.must(e.finish("one"))
	reads("after the end of one", kept, kept)
	e.must(e.finish("two"))
	reads("after both ends", kept, kept)
}

// checkErasureRace begins and decides erasures while others write to the
// streams and start new generations.
func checkErasureRace(t *testing.T, e *erasureCell) {
	const streams, writers = 6, 3
	e.must(e.start("list@v0", generation("g0", "placed"), false))
	var wg sync.WaitGroup
	var mu sync.Mutex
	stored := map[string]int{}
	begun := make([]*v.StreamErasure, streams)
	started := map[string]bool{"list@v0": true}
	for i := range streams {
		id := fmt.Sprint("r", i)
		for range writers {
			wg.Go(func() {
				for n := 0; n < 400; n++ {
					out, err := e.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: id}.Build())
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					d := e.order(orders(), id, out.GetThroughVersion(), placed)
					mu.Unlock()
					switch _, err := e.CommitDecision(t.Context(), d); {
					case err == nil:
						mu.Lock()
						stored[id]++
						mu.Unlock()
					case emission.IsClosed(err):
						return
					case connect.CodeOf(err) != connect.CodeAborted:
						t.Error(err)
						return
					}
				}
				t.Error("nobody closed", id)
			})
		}
		wg.Go(func() {
			name := fmt.Sprint("list@v", i+1)
			_, err := e.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: generation(name, "placed")}.Build())
			if err == nil {
				mu.Lock()
				started[name] = true
				mu.Unlock()
			} else if !emission.IsClosed(err) && !cellstate.Incompatible(err) {
				t.Error(name, err)
			}
		})
		wg.Go(func() {
			time.Sleep(time.Duration(i) * 5 * time.Millisecond)
			op, err := e.beginErasure(fmt.Sprint("op", i), id)
			for deadline := time.Now().Add(20 * time.Second); connect.CodeOf(err) == connect.CodeUnavailable && time.Now().Before(deadline); op, err = e.beginErasure(fmt.Sprint("op", i), id) {
				time.Sleep(5 * time.Millisecond)
			}
			if err != nil {
				t.Error(err)
			}
			begun[i] = op
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	for i, op := range begun {
		id := fmt.Sprint("r", i)
		if n := int(e.length(id)); n != stored[id] {
			t.Errorf("%s has %d events and %d commits succeeded", id, n, stored[id])
		}
		if got := op.GetParticipants(); len(got) != 1 {
			t.Fatal(op)
		}
	}
	// The first one closed the registrations, and the others stay in.
	last := begun[streams-1].GetParticipants()[0].GetGenerations()
	if len(last) != len(started) {
		t.Errorf("the last erasure knows %q, and these started: %v", last, started)
	}
}
