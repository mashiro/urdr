package cellstate

import (
	"context"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// timerCell applies the timer transactions of one shard without a database.
type timerCell struct {
	t     *testing.T
	epoch string
	now   time.Time
	state map[string]*v.StateEntry
	// ledger is the one of the caller. notes is what the Cell asked it for, by
	// operation.
	ledger string
	notes  map[string][]*v.TimerNote
}

// newTimerCell returns one that requires the ledger "book".
func newTimerCell(t *testing.T) *timerCell {
	c := &timerCell{t: t, epoch: "one", now: time.Unix(1_800_000_000, 0).UTC(), ledger: "book", notes: map[string][]*v.TimerNote{}}
	c.enroll("book")
	return c
}

func (c *timerCell) enroll(ledger string) {
	if c.state == nil {
		c.state = map[string]*v.StateEntry{}
	}
	c.state[TimerLedgerKey] = v.StateEntry_builder{Key: TimerLedgerKey, Version: 1, Value: Put(TimerLedgerKey, TimerLedgerMark{Ledger: ledger}, 0).GetValue()}.Build()
}

// change records what the Cell asks for and repeats the call, as Recorder does.
func (c *timerCell) change(r *v.ChangeTimerRequest, cause *TimerCause) (*v.ChangeTimerResponse, error) {
	c.t.Helper()
	if c.ledger == "" {
		return c.once(r, cause)
	}
	evidence := v.TimerEvidence_builder{Ledger: c.ledger}.Build()
	r.SetEvidence(evidence)
	before := maps.Clone(c.state)
	out, err := c.once(r, cause)
	if err != nil || len(out.GetMissing()) == 0 {
		return out, err
	}
	if !maps.Equal(before, c.state) {
		c.t.Fatal("the Cell changed something before the ledger had it")
	}
	for _, note := range out.GetMissing() {
		c.notes[note.GetOperationId()] = append(c.notes[note.GetOperationId()], note)
	}
	evidence.SetRecorded(out.GetMissing())
	out, err = c.once(r, cause)
	if len(out.GetMissing()) != 0 {
		c.t.Fatal("the Cell asks again for", out.GetMissing())
	}
	return out, err
}

// noted reports whether the ledger was told this about the operation.
func (c *timerCell) noted(operation string, kind v.TimerNote_Kind) bool {
	return slices.ContainsFunc(c.notes[operation], func(n *v.TimerNote) bool { return n.GetKind() == kind })
}

func (c *timerCell) once(r *v.ChangeTimerRequest, cause *TimerCause) (*v.ChangeTimerResponse, error) {
	c.t.Helper()
	if err := CheckTimer(r); err != nil {
		return nil, err
	}
	tx := TimerTx{Source: "shop", Epoch: c.epoch, Now: c.now, Cause: cause, Mark: func(store.StreamRef) (StreamMark, error) { return StreamOpen, nil }, Read: func(keys ...string) ([]*v.StateEntry, error) {
		return Entries(keys, c.state), nil
	}}
	out, changes, err := tx.Change(r)
	if err != nil {
		if len(changes) != 0 {
			c.t.Fatal("a refused change writes", changes)
		}
		return nil, err
	}
	next, err := Update(c.state, v.ApplyStateRequest_builder{Changes: changes}.Build())
	if err != nil {
		c.t.Fatal(err)
	}
	for k, e := range next {
		if e == nil {
			delete(c.state, k)
		} else {
			c.state[k] = e
		}
	}
	if len(out.GetMissing()) == 0 {
		c.consistent()
	}
	return out, nil
}

// consistent checks that the due index holds exactly the waiting timers and the
// committed firings, and that the ledger was told of every one of them and of
// how the others ended.
func (c *timerCell) consistent() {
	c.t.Helper()
	want := map[string]bool{}
	for k, e := range c.state {
		if operation, ok := strings.CutPrefix(k, timerBookings); ok && c.ledger != "" {
			var b Booking
			if err := Decode(e, &b); err != nil {
				c.t.Fatal(err)
			}
			kind := v.TimerNote_KIND_RESERVED
			switch b.State {
			case v.TimerBooking_STATE_GIVEN_UP:
				kind = v.TimerNote_KIND_CANCELED
			case v.TimerBooking_STATE_CANCELED:
				if b.Scheduled != 0 { // Otherwise nobody ever scheduled it.
					kind = v.TimerNote_KIND_CANCELED
				} else {
					continue
				}
			case v.TimerBooking_STATE_REBOOKED:
				kind = v.TimerNote_KIND_REBOOKED
			case v.TimerBooking_STATE_UNSPECIFIED, v.TimerBooking_STATE_UNUSED, v.TimerBooking_STATE_SCHEDULED, v.TimerBooking_STATE_FIRING, v.TimerBooking_STATE_FIRED:
			}
			if !c.noted(operation, kind) {
				c.t.Fatalf("the ledger has no %v of %s in %v", kind, operation, b.State)
			}
		}
		if !strings.HasPrefix(k, timerNames) && !strings.HasPrefix(k, timerFirings) {
			continue
		}
		var timer Timer
		if err := Decode(e, &timer); err != nil {
			c.t.Fatal(err)
		}
		if timer.Schedule != nil {
			if c.ledger != "" && (!c.noted(timer.Schedule.Key, v.TimerNote_KIND_RESERVED) || timer.Ledger != c.ledger) {
				c.t.Fatalf("the ledger does not know %s", timer.Schedule.Key)
			}
			want[dueKey(timer.Epoch, k, timer.Schedule.Next)] = true
		}
	}
	for k := range c.state {
		if strings.HasPrefix(k, "due/") && !want[k] {
			c.t.Fatalf("a due entry without a timer: %s", k)
		}
		delete(want, k)
	}
	if len(want) != 0 {
		c.t.Fatalf("timers without a due entry: %v", want)
	}
}

// due returns the operations that the index offers, and where they are.
func (c *timerCell) due() map[string]*v.TimerFiring {
	c.t.Helper()
	out := map[string]*v.TimerFiring{}
	for k, e := range c.state {
		var timer Timer
		if !strings.HasPrefix(k, timerNames) && !strings.HasPrefix(k, timerFirings) {
			continue
		}
		if err := Decode(e, &timer); err != nil {
			c.t.Fatal(err)
		}
		if timer.Schedule == nil || timer.Epoch != c.epoch {
			continue
		}
		f := v.TimerFiring_builder{OperationId: timer.Schedule.Key}.Build()
		if strings.HasPrefix(k, timerFirings) {
			f.SetVersion(e.GetVersion())
		}
		out[timer.Schedule.Key] = f
	}
	return out
}

// attempts returns how often the only scheduled command has failed.
func (c *timerCell) attempts() int {
	c.t.Helper()
	for k, e := range c.state {
		if !strings.HasPrefix(k, timerNames) && !strings.HasPrefix(k, timerFirings) {
			continue
		}
		var timer Timer
		if err := Decode(e, &timer); err != nil {
			c.t.Fatal(err)
		}
		if timer.Schedule != nil {
			return timer.Schedule.Attempts
		}
	}
	c.t.Fatal("nothing is scheduled")
	return 0
}

func (c *timerCell) wantCode(what string, err error, want connect.Code) {
	c.t.Helper()
	if connect.CodeOf(err) != want {
		c.t.Fatalf("%s: got %v, want %v", what, err, want)
	}
}

var actionTimer = v.TimerName_builder{Kind: v.TimerName_KIND_ACTION, Owner: "unpaid", Command: "x.v1.Cancel", Id: "order/1"}.Build()

func scheduled(request string, due time.Time) *v.ScheduledRequest {
	return v.ScheduledRequest_builder{
		Request: []byte(request), Targets: []*v.StreamName{v.StreamName_builder{Type: "order", Id: "1"}.Build()},
		InputDigest: []byte(request), Due: timestamppb.New(due),
	}.Build()
}

func cause(epoch, stream string, version uint64) *TimerCause {
	pos := store.Position{Source: "shop", Epoch: epoch, Key: stream + string(rune('0'+version))}.String()
	return &TimerCause{Stream: store.StreamRef{Type: "order", ID: stream}, Version: version, Position: pos}
}

func (c *timerCell) react(by *TimerCause, s *v.ScheduledRequest) (*v.ChangeTimerResponse, error) {
	c.t.Helper()
	return c.change(v.ChangeTimerRequest_builder{Timer: actionTimer, Reaction: v.TimerReaction_builder{
		Subscriber: "orders", GrantId: "g", Position: by.Position, ProcessingId: "unpaid", Schedule: s,
	}.Build()}.Build(), by)
}

// claim lets the due time and an earlier lease pass first.
func (c *timerCell) claim(name *v.TimerName, f *v.TimerFiring) (*v.TimerFiring, error) {
	c.t.Helper()
	c.now = c.now.Add(time.Hour)
	out, err := c.change(v.ChangeTimerRequest_builder{Timer: name, Claim: f}.Build(), nil)
	if err != nil {
		return nil, err
	}
	return v.TimerFiring_builder{OperationId: f.GetOperationId(), Version: out.GetFiringVersion()}.Build(), nil
}

func (c *timerCell) settle(name *v.TimerName, f *v.TimerFiring) error {
	c.t.Helper()
	_, err := c.change(v.ChangeTimerRequest_builder{Timer: name, Settle: f}.Build(), nil)
	return err
}

func (c *timerCell) decide(name *v.TimerName, kind v.TimerDecision_Kind, id string) (*v.ChangeTimerResponse, error) {
	c.t.Helper()
	d := v.TimerDecision_builder{Kind: kind, OperationId: id, Actor: "ops"}
	if kind == v.TimerDecision_KIND_REBOOK {
		d.Evidence = "ticket"
	}
	return c.change(v.ChangeTimerRequest_builder{Timer: name, Decide: d.Build()}.Build(), nil)
}

// An attempt of a process that cannot decide the command is none. Otherwise the first
// real failure would be followed by a long wait.
func TestARefusalOfAFormerReleaseIsNoAttempt(t *testing.T) {
	c := newTimerCell(t)
	if _, err := c.react(cause("one", "a", 5), scheduled("first", c.now)); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		later bool
		want  int
	}{{true, 0}, {true, 0}, {false, 1}, {true, 1}} {
		f, err := c.claim(actionTimer, only(t, c.due()))
		if err != nil {
			t.Fatal(err)
		}
		f.SetRetryAt(timestamppb.New(c.now))
		f.SetLaterRelease(step.later)
		if err := c.settle(actionTimer, f); err != nil {
			t.Fatal(err)
		}
		if got := c.attempts(); got != step.want {
			t.Errorf("after an attempt with later release %v: %d attempts, want %d", step.later, got, step.want)
		}
	}
}

func only(t *testing.T, due map[string]*v.TimerFiring) *v.TimerFiring {
	t.Helper()
	if len(due) != 1 {
		t.Fatalf("due %v, want one", due)
	}
	for _, f := range due {
		return f
	}
	return nil
}

func TestTheOwningStreamOrdersATimer(t *testing.T) {
	c := newTimerCell(t)
	at := c.now.Add(time.Hour)
	// The cancellation arrives first and takes the timer.
	if _, err := c.react(cause("one", "a", 2), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.react(cause("one", "a", 1), scheduled("old", at)); err != nil {
		t.Fatal(err)
	}
	if got := c.due(); len(got) != 0 {
		t.Fatal("an older event revived the timer", got)
	}
	_, err := c.react(cause("one", "b", 9), scheduled("other", at))
	c.wantCode("another stream", err, connect.CodeFailedPrecondition)
	if _, err := c.react(cause("one", "a", 3), scheduled("new", at)); err != nil {
		t.Fatal(err)
	}
	first := only(t, c.due()).GetOperationId()

	// The same event again changes nothing, and keeps the first due time.
	out, err := c.react(cause("one", "a", 3), scheduled("new", at.Add(time.Minute)))
	if err != nil || !out.GetDue().AsTime().Equal(at) {
		t.Fatal(out, err)
	}
	if again := only(t, c.due()).GetOperationId(); again != first {
		t.Fatal("a redelivery made another operation")
	}
	for name, s := range map[string]*v.ScheduledRequest{"another request": scheduled("changed", at), "a cancellation": nil} {
		_, err := c.react(cause("one", "a", 3), s)
		c.wantCode(name+" of the same event", err, connect.CodeFailedPrecondition)
	}
	// Another release can choose other streams. The first ones stay.
	moved := scheduled("new", at)
	moved.GetTargets()[0].SetId("2")
	if _, err := c.react(cause("one", "a", 3), moved); err != nil {
		t.Fatal(err)
	}
	if again := only(t, c.due()).GetOperationId(); again != first {
		t.Fatal("another release made another operation")
	}

	// Neither a firing nor a cancellation forgets the last event.
	f, err := c.claim(actionTimer, only(t, c.due()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.react(cause("one", "a", 3), scheduled("new", at)); err != nil {
		t.Fatal(err)
	}
	if got := only(t, c.due()); got.GetVersion() != f.GetVersion() {
		t.Fatal("a redelivery scheduled the timer again after it fired")
	}
	if err := c.settle(actionTimer, f); err != nil {
		t.Fatal(err)
	}
	if _, err := c.react(cause("one", "a", 3), scheduled("new", at)); err != nil || len(c.due()) != 0 {
		t.Fatal(c.due(), err)
	}
}

func TestACommittedFiringOutlivesItsTimer(t *testing.T) {
	c := newTimerCell(t)
	if _, err := c.react(cause("one", "a", 1), scheduled("first", c.now)); err != nil {
		t.Fatal(err)
	}
	waiting := only(t, c.due())
	f, err := c.claim(actionTimer, waiting)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.claim(actionTimer, waiting)
	c.wantCode("a second worker", err, connect.CodeAborted)
	// The next event takes the name while the first firing is under way.
	if _, err := c.react(cause("one", "a", 2), scheduled("second", c.now)); err != nil {
		t.Fatal(err)
	}
	stale := v.TimerFiring_builder{OperationId: TimerOperation(actionTimer, cause("one", "a", 5).Position)}.Build()
	_, err = c.claim(actionTimer, stale)
	c.wantCode("a claim of what does not hold the timer", err, connect.CodeAborted)
	if got := c.due(); len(got) != 2 {
		t.Fatal("the replacement lost a request", got)
	}
	if err := c.settle(actionTimer, v.TimerFiring_builder{OperationId: f.GetOperationId(), Version: f.GetVersion(), RetryAt: timestamppb.New(c.now.Add(time.Second))}.Build()); err != nil {
		t.Fatal(err)
	}
	// A cancellation does not withdraw the committed firing either.
	if _, err := c.react(cause("one", "a", 3), nil); err != nil {
		t.Fatal(err)
	}
	retry := only(t, c.due())
	if retry.GetOperationId() != f.GetOperationId() {
		t.Fatal("the cancellation took the wrong request", retry)
	}
	c.wantCode("a worker with an old lease", c.settle(actionTimer, f), connect.CodeAborted)
	next, err := c.claim(actionTimer, retry)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.settle(actionTimer, next); err != nil || len(c.due()) != 0 {
		t.Fatal(c.due(), err)
	}
	_, err = c.claim(actionTimer, retry)
	c.wantCode("a firing that is done", err, connect.CodeAborted)
	_, err = c.claim(actionTimer, waiting)
	c.wantCode("the right to fire twice", err, connect.CodeAborted)
}

var directTimer = v.TimerName_builder{Kind: v.TimerName_KIND_DIRECT, Command: "x.v1.Cancel", Id: "remind"}.Build()

func (c *timerCell) reserve(id string, generation uint64, s *v.ScheduledRequest) (*v.TimerBooking, error) {
	c.t.Helper()
	out, err := c.change(v.ChangeTimerRequest_builder{Timer: directTimer, Reserve: v.TimerReservation_builder{Epoch: c.epoch, ReservationId: id, Generation: generation, Schedule: s}.Build()}.Build(), nil)
	return out.GetBooking(), err
}

func (c *timerCell) cancel(id string, s *v.ScheduledRequest) (*v.TimerBooking, error) {
	c.t.Helper()
	out, err := c.change(v.ChangeTimerRequest_builder{Timer: directTimer, Cancel: v.TimerReservation_builder{Epoch: c.epoch, ReservationId: id, Schedule: s}.Build()}.Build(), nil)
	return out.GetBooking(), err
}

func (c *timerCell) wantBooking(what string, b *v.TimerBooking, err error, state v.TimerBooking_State, generation, current uint64) {
	c.t.Helper()
	if err != nil || b.GetState() != state || b.GetGeneration() != generation || b.GetCurrentGeneration() != current {
		c.t.Fatalf("%s: %v %v, want %v at %d of %d", what, b, err, state, generation, current)
	}
}

func TestAReservationNeverTouchesItsSuccessor(t *testing.T) {
	c := newTimerCell(t)
	req := scheduled("a", c.now.Add(time.Hour))
	b, err := c.reserve("A", 0, req)
	c.wantBooking("schedule A", b, err, v.TimerBooking_STATE_SCHEDULED, 1, 1)
	_, err = c.reserve("B", 1, req)
	c.wantCode("a name that A holds", err, connect.CodeAlreadyExists)
	b, err = c.cancel("A", req)
	c.wantBooking("cancel A", b, err, v.TimerBooking_STATE_CANCELED, 2, 2)
	_, err = c.reserve("B", 1, req)
	c.wantCode("a stale generation", err, connect.CodeAborted)
	b, err = c.reserve("B", 2, req)
	c.wantBooking("schedule B", b, err, v.TimerBooking_STATE_SCHEDULED, 3, 3)

	b, err = c.cancel("A", req)
	c.wantBooking("cancel A again", b, err, v.TimerBooking_STATE_CANCELED, 2, 3)
	b, err = c.reserve("A", 0, req)
	c.wantBooking("schedule A again", b, err, v.TimerBooking_STATE_CANCELED, 1, 3)
	for name, changed := range map[string]*v.ScheduledRequest{"request": scheduled("b", c.now.Add(time.Hour)), "time": scheduled("a", c.now)} {
		_, err := c.reserve("B", 2, changed)
		c.wantCode("another "+name+" under B", err, connect.CodeFailedPrecondition)
	}
	_, err = c.cancel("B", scheduled("b", c.now))
	c.wantCode("a cancellation of another request", err, connect.CodeFailedPrecondition)

	f, err := c.claim(directTimer, only(t, c.due()))
	if err != nil {
		t.Fatal(err)
	}
	b, err = c.cancel("B", req)
	c.wantBooking("cancel B after its firing", b, err, v.TimerBooking_STATE_FIRING, 4, 4)
	b, err = c.reserve("C", 4, req)
	c.wantBooking("schedule C", b, err, v.TimerBooking_STATE_SCHEDULED, 5, 5)
	if err := c.settle(directTimer, f); err != nil {
		t.Fatal(err)
	}
	b, err = c.reserve("B", 2, req)
	c.wantBooking("schedule B again", b, err, v.TimerBooking_STATE_FIRED, 3, 5)
	if got := only(t, c.due()); got.GetVersion() != 0 {
		t.Fatal("the end of B removed C", got)
	}
}

func TestACancellationBeforeItsScheduleBlocksOnlyThatID(t *testing.T) {
	c := newTimerCell(t)
	req := scheduled("a", c.now)
	b, err := c.cancel("A", req)
	c.wantBooking("cancel A", b, err, v.TimerBooking_STATE_CANCELED, 0, 0)
	_, err = c.reserve("A", 0, req)
	c.wantCode("schedule A late", err, connect.CodeFailedPrecondition)
	b, err = c.reserve("B", 0, req)
	c.wantBooking("schedule B", b, err, v.TimerBooking_STATE_SCHEDULED, 1, 1)
}

func TestARestoreHoldsEveryOperation(t *testing.T) {
	c := newTimerCell(t)
	req := scheduled("a", c.now)
	if _, err := c.react(cause("one", "a", 1), req); err != nil {
		t.Fatal(err)
	}
	if _, err := c.reserve("A", 0, req); err != nil {
		t.Fatal(err)
	}
	waiting := c.due()
	c.epoch = "two"
	if len(c.due()) != 0 {
		t.Fatal("a schedule from before the restore is due")
	}
	reaction := TimerOperation(actionTimer, cause("one", "a", 1).Position)
	reservation := ReservationOperation("shop", "one", directTimer, "A")
	for name, id := range map[*v.TimerName]string{actionTimer: reaction, directTimer: reservation} {
		_, err := c.claim(name, waiting[id])
		c.wantCode("a claim from before the restore", err, connect.CodeFailedPrecondition)
	}
	// The event is delivered again. It neither revives nor replaces the timer.
	if _, err := c.react(cause("one", "a", 1), req); err != nil || len(c.due()) != 0 {
		t.Fatal(c.due(), err)
	}
	// An event of the backup may have set its timer after the backup too.
	if _, err := c.react(cause("one", "a", 2), req); err != nil || len(c.due()) != 0 {
		t.Fatal(c.due(), err)
	}
	reaction = TimerOperation(actionTimer, cause("one", "a", 2).Position)
	_, err := c.reserve("B", 1, req)
	c.wantCode("a name with a held reservation", err, connect.CodeAlreadyExists)

	for name, id := range map[*v.TimerName]string{actionTimer: reaction, directTimer: reservation} {
		out, err := c.decide(name, v.TimerDecision_KIND_REBOOK, id)
		if err != nil || out.GetOperationId() == "" || out.GetOperationId() == id {
			t.Fatal(out, err)
		}
		again, err := c.decide(name, v.TimerDecision_KIND_REBOOK, id)
		if err != nil || again.GetOperationId() != out.GetOperationId() {
			t.Fatal("a repeated decision made another operation", again, err)
		}
	}
	if _, err := c.react(cause("one", "a", 2), req); err != nil || len(c.due()) != 2 {
		t.Fatal(c.due(), err)
	}
	b, err := c.cancel("A", req)
	c.wantBooking("cancel the reservation under the new epoch", b, err, v.TimerBooking_STATE_CANCELED, 3, 3)
	_, err = c.decide(actionTimer, v.TimerDecision_KIND_REBOOK, only(t, c.due()).GetOperationId())
	c.wantCode("rebooking a timer of this epoch", err, connect.CodeFailedPrecondition)
}

func TestARestoreHoldsACommittedFiring(t *testing.T) {
	for _, kind := range []v.TimerDecision_Kind{v.TimerDecision_KIND_REBOOK, v.TimerDecision_KIND_LINK, v.TimerDecision_KIND_GIVE_UP} {
		c := newTimerCell(t)
		req := scheduled("a", c.now)
		if _, err := c.reserve("A", 0, req); err != nil {
			t.Fatal(err)
		}
		f, err := c.claim(directTimer, only(t, c.due()))
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.decide(directTimer, v.TimerDecision_KIND_LINK, f.GetOperationId())
		c.wantCode("closing a firing of this epoch", err, connect.CodeFailedPrecondition)
		c.epoch = "two"
		_, err = c.claim(directTimer, f)
		c.wantCode("another attempt", err, connect.CodeFailedPrecondition)
		c.wantCode("a late report", c.settle(directTimer, f), connect.CodeFailedPrecondition)
		_, err = c.decide(directTimer, v.TimerDecision_KIND_CANCEL, f.GetOperationId())
		c.wantCode("canceling a committed firing", err, connect.CodeFailedPrecondition)
		out, err := c.decide(directTimer, kind, f.GetOperationId())
		if err != nil {
			t.Fatal(err)
		}
		if kind == v.TimerDecision_KIND_REBOOK {
			if got := only(t, c.due()); got.GetOperationId() != out.GetOperationId() || got.GetVersion() == 0 {
				t.Fatal("the committed firing became a timer again", got)
			}
		} else if len(c.due()) != 0 {
			t.Fatal(c.due())
		}
	}
}

// A rebooked reservation keeps its ID. A caller may have used that ID already
// in the new epoch.
func TestARebookingNeedsAnUnusedReservation(t *testing.T) {
	c := newTimerCell(t)
	req := scheduled("a", c.now)
	if _, err := c.reserve("A", 0, req); err != nil {
		t.Fatal(err)
	}
	id := only(t, c.due()).GetOperationId()
	c.epoch = "two"
	if _, err := c.cancel("A", req); err != nil {
		t.Fatal(err)
	}
	_, err := c.decide(directTimer, v.TimerDecision_KIND_REBOOK, id)
	c.wantCode("rebooking under a used ID", err, connect.CodeFailedPrecondition)
	if _, err := c.decide(directTimer, v.TimerDecision_KIND_CANCEL, id); err != nil {
		t.Fatal(err)
	}
}

func TestAnOperatorDecision(t *testing.T) {
	c := newTimerCell(t)
	req := scheduled("a", c.now)
	if _, err := c.react(cause("one", "a", 1), req); err != nil {
		t.Fatal(err)
	}
	id := only(t, c.due()).GetOperationId()
	_, err := c.decide(actionTimer, v.TimerDecision_KIND_GIVE_UP, id)
	c.wantCode("giving up a timer that did not fire", err, connect.CodeFailedPrecondition)
	if _, err := c.decide(actionTimer, v.TimerDecision_KIND_CANCEL, id); err != nil || len(c.due()) != 0 {
		t.Fatal(c.due(), err)
	}
	_, err = c.decide(actionTimer, v.TimerDecision_KIND_CANCEL, id)
	c.wantCode("canceling again", err, connect.CodeNotFound)
	// The event is delivered again after the operator canceled its timer.
	if _, err := c.react(cause("one", "a", 1), req); err != nil || len(c.due()) != 0 {
		t.Fatal(c.due(), err)
	}
	var kinds []RequestKind
	for k, e := range c.state {
		if strings.HasPrefix(k, "request/") {
			var r Request
			if err := Decode(e, &r); err != nil || r.Actor != "ops" || r.Name != id {
				t.Fatal(r, err)
			}
			kinds = append(kinds, r.Kind)
		}
	}
	if !slices.Equal(kinds, []RequestKind{RequestUnschedule}) {
		t.Fatal(kinds)
	}
}

// TestRandomReservations compares reservations with the history of the calls
// that succeeded: a scheduled ID fires once unless it was canceled first.
func TestRandomReservations(t *testing.T) {
	for seed := range uint64(200) {
		r := rand.New(rand.NewPCG(seed, 1))
		c := newTimerCell(t)
		req := scheduled("a", c.now)
		ids := []string{"A", "B", "C"}
		held, fired, canceled, runs := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]int{}
		op := map[string]string{}
		for _, id := range ids {
			op[ReservationOperation("shop", "one", directTimer, id)] = id
		}
		var generation uint64
		var leases []*v.TimerFiring
		for range 60 {
			id := ids[r.IntN(len(ids))]
			switch r.IntN(5) {
			case 0:
				guess := generation - min(generation, uint64(r.IntN(2)))
				_, err := c.reserve(id, guess, req)
				known := held[id] || fired[id] || canceled[id]
				free := !slices.ContainsFunc(ids, func(id string) bool { return held[id] })
				if !known && guess == generation && free {
					if err != nil {
						t.Fatalf("seed %d: %v", seed, err)
					}
					held[id] = true
					generation++
				} else if !known && err == nil {
					t.Fatalf("seed %d: scheduled %s on generation %d of %d, free %v", seed, id, guess, generation, free)
				}
			case 1:
				b, err := c.cancel(id, req)
				if err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
				if held[id] {
					generation++
				}
				if !fired[id] {
					held[id], canceled[id] = false, true
				}
				if (b.GetState() == v.TimerBooking_STATE_CANCELED) != canceled[id] || b.GetCurrentGeneration() != generation {
					t.Fatalf("seed %d: %s is %v at %d", seed, id, b, generation)
				}
			case 2:
				for operation, f := range c.due() {
					claimed, err := c.claim(directTimer, f)
					if err != nil {
						t.Fatalf("seed %d: %v", seed, err)
					}
					if id := op[operation]; f.GetVersion() == 0 {
						if canceled[id] || fired[id] || !held[id] {
							t.Fatalf("seed %d: %s fired, held %v, canceled %v, fired %v", seed, id, held[id], canceled[id], fired[id])
						}
						held[id], fired[id] = false, true
						generation++
					}
					leases = append(leases, claimed)
				}
			case 3, 4:
				if len(leases) == 0 {
					continue
				}
				f := leases[r.IntN(len(leases))]
				if err := c.settle(directTimer, f); err == nil {
					runs[op[f.GetOperationId()]]++
				} else {
					c.wantCode("an old lease", err, connect.CodeAborted)
				}
			}
		}
		for operation, f := range c.due() {
			if f.GetVersion() != 0 {
				runs[op[operation]]++
			}
		}
		for _, id := range ids {
			want := 0
			if fired[id] {
				want = 1
			}
			if runs[id] != want {
				t.Fatalf("seed %d: %s ended %d times, fired %v", seed, id, runs[id], fired[id])
			}
		}
	}
}

func TestTimerEntriesNeedTheirOwnCall(t *testing.T) {
	for _, key := range []string{timerNames + "x", timerFirings + "x", timerBookings + "x", DueQueue("one") + "1/x", EffectPrefix + "x"} {
		for _, change := range []*v.StateChange{Put(key, 1, Any), Delete(key, Any)} {
			err := CheckApply(1, v.ApplyStateRequest_builder{Changes: []*v.StateChange{change}}.Build())
			if connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Errorf("%s: %v", key, err)
			}
		}
	}
}

func TestATimerChangeIsChecked(t *testing.T) {
	ok := scheduled("a", time.Unix(1, 0))
	for name, r := range map[string]*v.ChangeTimerRequest{
		"no change":                 v.ChangeTimerRequest_builder{Timer: actionTimer}.Build(),
		"no timer":                  v.ChangeTimerRequest_builder{Claim: v.TimerFiring_builder{OperationId: "x"}.Build()}.Build(),
		"a reservation of an owner": v.ChangeTimerRequest_builder{Timer: actionTimer, Reserve: v.TimerReservation_builder{Epoch: "one", ReservationId: "A", Schedule: ok}.Build()}.Build(),
		"a reaction without owner":  v.ChangeTimerRequest_builder{Timer: directTimer, Reaction: v.TimerReaction_builder{Subscriber: "s", GrantId: "g", Position: "p"}.Build()}.Build(),
		"a reaction without grant":  v.ChangeTimerRequest_builder{Timer: actionTimer, Reaction: v.TimerReaction_builder{Subscriber: "s", Position: "p", ProcessingId: "unpaid"}.Build()}.Build(),
		"no due time":               v.ChangeTimerRequest_builder{Timer: directTimer, Reserve: v.TimerReservation_builder{Epoch: "one", ReservationId: "A", Schedule: &v.ScheduledRequest{}}.Build()}.Build(),
		"no evidence":               v.ChangeTimerRequest_builder{Timer: directTimer, Decide: v.TimerDecision_builder{Kind: v.TimerDecision_KIND_REBOOK, OperationId: "timer/x", Evidence: " "}.Build()}.Build(),
		"long evidence":             v.ChangeTimerRequest_builder{Timer: directTimer, Decide: v.TimerDecision_builder{Kind: v.TimerDecision_KIND_REBOOK, OperationId: "timer/x", Evidence: strings.Repeat("x", 4097)}.Build()}.Build(),
	} {
		if err := CheckTimer(r); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestOnlyTheOwnersHandlersChangeATimer(t *testing.T) {
	h := func(id, owner string) *v.GroupHandler {
		return v.GroupHandler_builder{StreamType: "order", EventUnion: "x.v1.E", Cases: []string{"a"}, ProcessingId: id, TimerOwner: owner}.Build()
	}
	g := v.GroupContract_builder{Handlers: []*v.GroupHandler{h("unpaid", ""), h("paid", "unpaid"), h("other", "")}}.Build()
	r := v.StartSubscriberRequest_builder{Subscriber: "orders", Contract: g}.Build()
	contract, err := Registration(r)
	if err != nil {
		t.Fatal(err)
	}
	g.GetHandlers()[2].SetTimerOwner("elsewhere")
	if _, err := Registration(r); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("the owner is outside of the group", err)
	}
	g.GetHandlers()[2].SetTimerOwner("")
	changes, err := contract.Register(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	stored := changes[0]
	entry := v.StateEntry_builder{Value: stored.GetValue(), Version: 1}.Build()
	rec := v.ClusterRecord_builder{StreamType: "order", StreamId: "a", Version: 1}.Build()
	for _, tc := range []struct {
		name            string
		kind            v.TimerName_Kind
		subscriber      string
		handler, owner  string
		stored          *v.StateEntry
		rec             *v.ClusterRecord
		catch           *CatchUp
		skipped, denied bool
	}{
		{name: "its own", kind: v.TimerName_KIND_ACTION, handler: "unpaid", owner: "unpaid", stored: entry, rec: rec},
		{name: "a shared one", kind: v.TimerName_KIND_ACTION, handler: "paid", owner: "unpaid", stored: entry, rec: rec},
		{name: "one of another handler", kind: v.TimerName_KIND_ACTION, handler: "other", owner: "unpaid", stored: entry, rec: rec, denied: true},
		{name: "its own although it shares", kind: v.TimerName_KIND_ACTION, handler: "paid", owner: "paid", stored: entry, rec: rec, denied: true},
		{name: "a relay's from a group", kind: v.TimerName_KIND_REACTOR, owner: "orders", stored: entry, rec: rec, denied: true},
		{name: "a relay's", kind: v.TimerName_KIND_REACTOR, owner: "orders", rec: rec},
		{name: "another group's", kind: v.TimerName_KIND_REACTOR, owner: "bills", rec: rec, denied: true},
		{name: "a deleted event", kind: v.TimerName_KIND_REACTOR, owner: "orders", denied: true},
		{name: "a skipped event", kind: v.TimerName_KIND_REACTOR, owner: "orders", rec: rec, skipped: true, denied: true},
		{name: "outside of the parked stream", kind: v.TimerName_KIND_REACTOR, owner: "orders", rec: rec, catch: &CatchUp{Stream: store.StreamRef{Type: "order", ID: "a"}, From: 2, Through: 3}, denied: true},
	} {
		id := ""
		if tc.stored != nil {
			id = contract.ID
		}
		grant := Granted{Subscriber: "orders", ContractID: id, Contract: tc.stored, Event: tc.rec}
		if tc.catch != nil {
			grant.CatchUps = []CatchUp{*tc.catch}
		}
		if tc.skipped {
			skip := Put("x", Failure{Skipped: []string{"p"}}, 0)
			grant.Failure = v.StateEntry_builder{Value: skip.GetValue(), Version: 1}.Build()
		}
		_, err := grant.TimerCause(v.TimerName_builder{Kind: tc.kind, Owner: tc.owner, Command: "c", Id: "i"}.Build(),
			v.TimerReaction_builder{Subscriber: "orders", Position: "p", ProcessingId: tc.handler}.Build())
		if (err != nil) != tc.denied {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

// The Cell takes no change without the ledger that it was told to use.
func TestOnlyTheLedgerOfTheCellChangesTimers(t *testing.T) {
	c := newTimerCell(t)
	req := scheduled("a", c.now)
	for _, ledger := range []string{"", "other"} {
		c.ledger = ledger
		_, err := c.reserve("A", 0, req)
		c.wantCode("with the ledger "+ledger, err, connect.CodeFailedPrecondition)
	}
	// Migrate enrolls the ledger first.
	c = newTimerCell(t)
	c.enroll("")
	_, err := c.reserve("A", 0, req)
	c.wantCode("a ledger that the Cell does not know", err, connect.CodeFailedPrecondition)
}

// A command from before the ledger gets its record with the next change of it.
// Nothing shows what happened to it before, so it cannot be rebooked.
func TestACommandFromBeforeTheLedger(t *testing.T) {
	for _, kind := range []string{"cancel", "claim", "rebook"} {
		c := newTimerCell(t)
		c.ledger = ""
		c.enroll("")
		if _, err := c.reserve("A", 0, scheduled("a", c.now)); err != nil {
			t.Fatal(err)
		}
		f := only(t, c.due())
		if kind == "rebook" {
			c.epoch = "two"
			_, err := c.decide(directTimer, v.TimerDecision_KIND_REBOOK, f.GetOperationId())
			c.wantCode("rebooking without a ledger", err, connect.CodeFailedPrecondition)
			continue
		}
		c.enroll("book")
		c.ledger = "book"
		if kind == "cancel" {
			b, err := c.cancel("A", scheduled("a", c.now))
			c.wantBooking("cancel", b, err, v.TimerBooking_STATE_CANCELED, 2, 2)
		} else if _, err := c.claim(directTimer, f); err != nil {
			t.Fatal(err)
		}
		if !c.noted(f.GetOperationId(), v.TimerNote_KIND_RESERVED) || c.noted(f.GetOperationId(), v.TimerNote_KIND_CANCELED) != (kind == "cancel") {
			t.Fatal(kind, c.notes)
		}
	}
}

// An event that moves a timer ends the command before it, for good.
func TestAReplacedTimerIsCanceledInTheLedger(t *testing.T) {
	c := newTimerCell(t)
	if _, err := c.react(cause("one", "a", 1), scheduled("old", c.now)); err != nil {
		t.Fatal(err)
	}
	old := only(t, c.due()).GetOperationId()
	if _, err := c.react(cause("one", "a", 2), scheduled("new", c.now)); err != nil {
		t.Fatal(err)
	}
	next := only(t, c.due()).GetOperationId()
	if !c.noted(old, v.TimerNote_KIND_CANCELED) || c.noted(next, v.TimerNote_KIND_CANCELED) {
		t.Fatal(c.notes)
	}
}

// Only a reservation of an earlier epoch comes back from the ledger, under its
// own key and name.
func TestALostReservationComesBackOnce(t *testing.T) {
	c := newTimerCell(t)
	c.epoch = "two"
	revive := func(epoch, key string) (*v.ChangeTimerResponse, error) {
		return c.change(v.ChangeTimerRequest_builder{Timer: directTimer, Decide: v.TimerDecision_builder{
			Kind: v.TimerDecision_KIND_REBOOK, OperationId: key, Actor: "ops", Evidence: "ticket",
			Lost: v.TimerReservation_builder{Epoch: epoch, ReservationId: "A", Schedule: scheduled("a", c.now)}.Build(),
		}.Build()}.Build(), nil)
	}
	key := func(epoch string) string { return ReservationOperation("shop", epoch, directTimer, "A") }
	_, err := revive("one", key("other"))
	c.wantCode("another key", err, connect.CodeInvalidArgument)
	_, err = revive("two", key("two"))
	c.wantCode("a reservation of this epoch", err, connect.CodeFailedPrecondition)
	if _, err := c.reserve("B", 0, scheduled("b", c.now)); err != nil {
		t.Fatal(err)
	}
	_, err = revive("one", key("one"))
	c.wantCode("a name that is taken", err, connect.CodeAlreadyExists)
	if _, err := c.cancel("B", scheduled("b", c.now)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		out, err := revive("one", key("one"))
		if err != nil || out.GetOperationId() != key("two") {
			t.Fatal(out, err)
		}
	}
	if got := only(t, c.due()).GetOperationId(); got != key("two") {
		t.Fatal(got)
	}
	if !c.noted(key("one"), v.TimerNote_KIND_REBOOKED) || !c.noted(key("two"), v.TimerNote_KIND_RESERVED) {
		t.Fatal(c.notes)
	}
}

// damagedQueue records which timers the worker tries to claim.
type damagedQueue struct {
	Storage
	reads []string
}

func (*damagedQueue) Epoch() string { return "one" }

func (q *damagedQueue) ScanState(_ context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	var rows []*v.StateEntry
	for _, id := range []string{"a", "b", "c"} {
		key := dueKey(q.Epoch(), id, time.Unix(1, 0))
		if key <= r.GetAfter() {
			continue
		}
		data := []byte(`{"Command":"credit"}`)
		if id == "b" {
			data = []byte("{")
		}
		rows = append(rows, v.StateEntry_builder{Key: key, Value: data, Version: 1}.Build())
	}
	return v.ScanStateResponse_builder{Entries: rows}.Build(), nil
}

func (q *damagedQueue) GetState(_ context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	key := r.GetKeys()[0]
	q.reads = append(q.reads, key)
	return v.GetStateResponse_builder{Entries: []*v.StateEntry{v.StateEntry_builder{Key: key}.Build()}}.Build(), nil
}

func TestDamagedDueIndex(t *testing.T) {
	q := &damagedQueue{}
	w := TimerWorker{Runs: func(command string) bool { return command == "credit" }}
	var sweep DueSweep
	poll := func() error { return FireDue(t.Context(), q, 0, w, &sweep, func(int) {}) }
	if err := poll(); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("damage was not reported: %v", err)
	}
	if err := poll(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(q.reads, []string{"a", "c"}) {
		t.Fatalf("read %v, want the timers on both sides of the damaged entry", q.reads)
	}
}

// A process that lost the answer of its claim gets the same attempt again, but not
// more time, and no other process gets it.
func TestAClaimIsRepeatedWithinItsLease(t *testing.T) {
	c := newTimerCell(t)
	if _, err := c.react(cause("one", "a", 1), scheduled("first", c.now)); err != nil {
		t.Fatal(err)
	}
	try := func(f *v.TimerFiring, id string) (uint64, error) {
		out, err := c.change(v.ChangeTimerRequest_builder{Timer: actionTimer, Claim: v.TimerFiring_builder{
			OperationId: f.GetOperationId(), Version: f.GetVersion(), AttemptId: id,
		}.Build()}.Build(), nil)
		return out.GetFiringVersion(), err
	}
	for _, round := range []string{"the name", "a waiting firing"} {
		f := only(t, c.due())
		first, err := try(f, round)
		if err != nil {
			t.Fatal(round, err)
		}
		c.now = c.now.Add(FiringLease / 2)
		if again, err := try(f, round); err != nil || again != first {
			t.Fatalf("%s: repeated = %d, %v, want %d", round, again, err, first)
		}
		_, err = try(f, "another")
		c.wantCode(round+": another attempt", err, connect.CodeAborted)
		c.now = c.now.Add(FiringLease / 2)
		_, err = try(f, round)
		c.wantCode(round+": after the lease", err, connect.CodeAborted)
	}
	f := only(t, c.due())
	version, err := try(f, "last")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.settle(actionTimer, v.TimerFiring_builder{OperationId: f.GetOperationId(), Version: version, RetryAt: timestamppb.New(c.now.Add(time.Second))}.Build()); err != nil {
		t.Fatal(err)
	}
	_, err = try(f, "last")
	c.wantCode("an attempt that has ended", err, connect.CodeAborted)
}
