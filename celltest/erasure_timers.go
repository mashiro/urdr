package celltest

import (
	"fmt"
	"sync"
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// reserve makes a direct reservation of a command on orders.
func (e *erasureCell) reserve(name string, due time.Time, ids ...string) (string, error) {
	r := scheduledRequest("a", due)
	r.SetTargets(nil)
	for _, id := range ids {
		r.SetTargets(append(r.GetTargets(), v.StreamName_builder{Type: "order", Id: id}.Build()))
	}
	_, err := e.ChangeTimer(e.t.Context(), v.ChangeTimerRequest_builder{SourceEpoch: e.epoch, Timer: directTimer(name), Reserve: v.TimerReservation_builder{
		Epoch: e.epoch, ReservationId: "r", Schedule: r,
	}.Build()}.Build())
	return cellstate.ReservationOperation(source(e.t, e.Cell), e.epoch, directTimer(name), "r"), err
}

func (e *erasureCell) mustReserve(name string, due time.Time, ids ...string) string {
	e.t.Helper()
	operation, err := e.reserve(name, due, ids...)
	e.must(err)
	return operation
}

func (e *erasureCell) decideTimer(name, operation string, kind v.TimerDecision_Kind) error {
	_, err := e.ChangeTimer(e.t.Context(), v.ChangeTimerRequest_builder{SourceEpoch: e.epoch, Timer: directTimer(name), Decide: v.TimerDecision_builder{
		Kind: kind, OperationId: operation, Actor: "ops",
	}.Build()}.Build())
	return err
}

// checkErasureTimers decides an erasure only when no scheduled command of the
// stream waits, fires or has an unknown end.
func checkErasureTimers(t *testing.T, e *erasureCell) {
	ctx := t.Context()
	timers := timerCaller{e.Cell}
	past, later := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	for _, id := range []string{"a", "b"} {
		e.must(e.commitAt(id, placed))
	}
	waiting := e.mustReserve("waiting", later, "b", "a")
	due := e.mustReserve("due", past, "a")
	stuck := e.mustReserve("stuck", past, "a")
	e.mustReserve("other", later, "b")
	e.want("a deletion with a scheduled command", e.deleteStream("a"), refused)

	e.mustBeginErasure("one", "a")
	e.want("a reservation on a closed stream", second(e.reserve("new", later, "a")), emission.IsClosed)
	e.want("a reservation on two streams, one of them closed", second(e.reserve("new", later, "b", "a")), emission.IsClosed)
	e.mustReserve("beside", later, "b")
	draining := func(what string) {
		t.Helper()
		e.want("a decision with "+what, e.decide("one"), emission.IsDraining)
	}
	draining("a command that waits for its time")
	e.must(e.decideTimer("waiting", waiting, v.TimerDecision_KIND_CANCEL))
	fired, err := timers.claim(ctx, "due", due)
	e.must(err)
	tried, err := timers.claim(ctx, "stuck", stuck)
	e.must(err)
	draining("a committed firing")
	e.must(timers.settle(ctx, "due", fired))
	draining("an attempt with an unknown end")
	tried.SetRetryAt(scheduledRequest("", later).GetDue())
	e.must(timers.settle(ctx, "stuck", tried))
	draining("a firing that is tried again")
	e.must(e.decideTimer("stuck", stuck, v.TimerDecision_KIND_GIVE_UP))
	e.must(e.decide("one"))
	e.want("a reservation after the decision", second(e.reserve("new", later, "a")), cellatomic.IsDeleted)
	e.must(e.finish("one"))
	e.want("a reservation after the erasure", second(e.reserve("new", later, "a")), cellatomic.IsDeleted)

	e.mustBeginErasure("two", "b")
	e.must(e.abortErasure("two"))
	e.must(e.release("two"))
	e.mustReserve("again", later, "b")
}

// checkErasureReactions lets the events of the stream itself still schedule.
func checkErasureReactions(t *testing.T, e *erasureCell) {
	ctx := t.Context()
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: []string{"placed"}, ProcessingId: "placed"}.Build(),
	}}.Build()
	e.must(e.start("reminders", group, false))
	due := time.Now().Add(time.Hour)
	timer := func(id string) *v.TimerName {
		return cellstate.NameMessage(store.TimerName{Kind: store.TimerOfAction, Owner: "placed", Command: "add", ID: id})
	}
	var grant string
	var record *v.ClusterRecord
	pull := func() {
		t.Helper()
		out := e.pull("reminders")
		if len(out.GetGrant().GetRecords()) == 0 {
			t.Fatal("no event", out)
		}
		grant, record = out.GetGrant().GetGrantId(), out.GetGrant().GetRecords()[0]
	}
	ack := func() {
		t.Helper()
		_, err := e.Ack(ctx, v.AckRequest_builder{Subscriber: "reminders", GrantId: grant}.Build())
		e.must(err)
	}
	// react schedules a command on the stream to for the event.
	react := func(id, to string) error {
		s := scheduledRequest("a", due)
		s.SetTargets([]*v.StreamName{v.StreamName_builder{Type: "order", Id: to}.Build()})
		_, err := e.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: e.epoch, Timer: timer(id), Reaction: v.TimerReaction_builder{
			Subscriber: "reminders", GrantId: grant, Position: record.GetPosition(), ProcessingId: "placed", Schedule: s,
		}.Build()}.Build())
		return err
	}
	waits := func(id string) *store.Scheduled {
		t.Helper()
		all, err := cellstate.Schedules(ctx, e.Cell, store.ScheduleFilter{Owner: store.TimerOwner{Kind: store.TimerOfAction, Name: "placed"}})
		e.must(err)
		for _, sc := range all {
			if sc.Timer.ID == id {
				return &sc
			}
		}
		return nil
	}
	cancel := func(id string) {
		t.Helper()
		_, err := e.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: e.epoch, Timer: timer(id), Decide: v.TimerDecision_builder{
			Kind: v.TimerDecision_KIND_CANCEL, OperationId: waits(id).Key, Actor: "ops",
		}.Build()}.Build())
		e.must(err)
	}

	e.must(e.commitAt("a", placed))
	e.mustBeginErasure("one", "a")
	pull()
	e.must(react("own", "a"))
	ack()
	if waits("own") == nil {
		t.Fatal("the reaction to an event of the closed stream was lost")
	}
	e.want("a decision with the command of its event", e.decide("one"), emission.IsDraining)
	cancel("own")

	// Another stream waits like a command does. After the decision it goes on
	// without a command that could never run.
	e.must(e.commitAt("b", placed))
	pull()
	e.want("another stream that schedules on the closed one", react("other", "a"), emission.IsClosed)
	e.must(e.decide("one"))
	for range 2 {
		e.must(react("other", "a"))
	}
	ack()
	if sc := waits("other"); sc != nil {
		t.Error("a command on an erased stream was scheduled:", sc)
	}
	e.must(e.finish("one"))

	// The event of a stream can schedule a command on another one.
	e.must(e.commitAt("c", placed))
	pull()
	e.must(react("far", "b"))
	ack()
	e.mustBeginErasure("two", "c")
	e.want("a decision with a command that an event of the stream scheduled", e.decide("two"), emission.IsDraining)
	cancel("far")
	e.must(e.decide("two"))
	e.must(e.finish("two"))
}

// checkErasureTimerRace reserves while another caller erases. Either the
// reservation is refused, or the erasure waits for it.
func checkErasureTimerRace(t *testing.T, e *erasureCell) {
	const rounds = 12
	later := time.Now().Add(time.Hour)
	for i := range rounds {
		id := fmt.Sprint("s", i)
		if i%2 == 0 {
			e.must(e.commitAt(id, placed))
		}
		var reserved, decided error
		var calls sync.WaitGroup
		calls.Go(func() { _, reserved = e.reserve(id, later, id) })
		calls.Go(func() {
			if _, decided = e.beginErasure("op-"+id, id); decided == nil {
				decided = e.decide("op-" + id)
			}
		})
		calls.Wait()
		if reserved != nil && !emission.IsClosed(reserved) && !cellatomic.IsDeleted(reserved) {
			t.Fatal("the reservation:", reserved)
		}
		if decided != nil && !emission.IsDraining(decided) {
			t.Fatal("the erasure:", decided)
		}
		if (reserved == nil) == (decided == nil) {
			t.Fatalf("round %d: the reservation %v and the erasure %v", i, reserved, decided)
		}
	}
}
