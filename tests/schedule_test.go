package urdr_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// scheduled counts the commands scheduled in the database.
func scheduled(t *testing.T, f *fixture) int {
	t.Helper()
	items, err := cellstate.Schedules(t.Context(), f.cell, store.ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	return len(items)
}

// scheduleNew schedules cmd under a name that was never used.
func scheduleNew[S any, C proto.Message](ctx context.Context, c *urdr.Command[S, C], name string, at time.Time, cmd C) (urdr.Reservation, error) {
	r, err := c.NewReservation(ctx, name)
	if err != nil {
		return r, err
	}
	_, err = c.ScheduleAt(ctx, r, 0, at, cmd)
	return r, err
}

func wantStatus(t *testing.T, what string, got urdr.ReservationStatus, err error, state urdr.ReservationState, generation, current uint64) {
	t.Helper()
	if err != nil || got.State != state || got.Generation != generation || got.Current != current {
		t.Fatalf("%s: %+v %v, want %s at %d of %d", what, got, err, state, generation, current)
	}
}

// firingCell counts the decisions whose outcome the Cell has to keep, because
// they belong to a committed firing.
type firingCell struct {
	urdr.Cell
	firing, other atomic.Int32
}

func (c *firingCell) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	if r.GetFiring() {
		c.firing.Add(1)
	} else {
		c.other.Add(1)
	}
	return c.Cell.CommitDecision(ctx, r)
}

func (c *firingCell) CommitAtomic(ctx context.Context, r *urdrv1.CommitAtomicRequest) (*urdrv1.CommitAtomicResponse, error) {
	for _, d := range r.GetDecisions() {
		if d.GetFiring() {
			c.firing.Add(1)
		} else {
			c.other.Add(1)
		}
	}
	return c.Cell.CommitAtomic(ctx, r)
}

func TestTheCellKnowsTheDecisionsOfFirings(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, another := testStore(t)
	cell := &firingCell{Cell: another()}
	f := newFixtureFor(db, func() urdr.Cell { return cell })
	move := newTransfer(f)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(ctx, f.deposit, "one stream", time.Now(), depositReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(ctx, move, "two streams", time.Now(), transferReq("a", "b", 1)); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "both commands run", func() bool { return scheduled(t, f) == 0 && f.balance(t, "a") == 9 })
	if firing, other := cell.firing.Load(), cell.other.Load(); firing < 3 || other != 1 {
		t.Errorf("%d decisions of firings and %d others, want at least 3 and 1", firing, other)
	}
}

func TestARequestSchedulesACommand(t *testing.T) {
	t.Parallel()
	ctx := urdr.WithActor(context.Background(), "user:7")
	f := newFixture(t)
	f.migrate(t)
	run(t, f.app)
	const delay = 300 * time.Millisecond

	scheduledAt := time.Now()
	r, err := scheduleNew(ctx, f.deposit, "bonus-1", scheduledAt.Add(delay), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the deposit is made", func() bool { return f.balance(t, "1") > 0 })
	if elapsed := time.Since(scheduledAt); elapsed < delay-50*time.Millisecond {
		t.Errorf("the deposit came after %v, before it was due", elapsed)
	}
	if got := f.balance(t, "1"); got != 5 {
		t.Errorf("balance = %d, want 5", got)
	}
	eventually(t, "the schedule is cleared", func() bool { return scheduled(t, f) == 0 })
	// Neither the same call nor a cancellation makes it run again.
	status, err := f.deposit.ScheduleAt(ctx, r, 0, scheduledAt.Add(delay), depositReq("1", 5))
	wantStatus(t, "the same call after the firing", status, err, urdr.ReservationFired, 1, 2)
	status, err = f.deposit.Unschedule(ctx, r, depositReq("1", 5))
	wantStatus(t, "a cancellation after the firing", status, err, urdr.ReservationFired, 2, 2)
	if got := scheduled(t, f); got != 0 {
		t.Errorf("scheduled = %d, want none", got)
	}
	// The event carries the request's actor.
	history, err := f.accounts.History(ctx, "1", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(history.Events) != 1 || history.Events[0].Metadata.Actor != "user:7" || history.Events[0].Metadata.CausedBy != "" {
		t.Errorf("history = %+v, want one event by user:7 caused by no event", history.Events)
	}
}

// A name holds one reservation at a time, and every call about one says which.
func TestAReservationHoldsItsName(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	due := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	a, err := f.deposit.NewReservation(ctx, "bonus-1")
	if err != nil {
		t.Fatal(err)
	}
	status, err := f.deposit.Reserved(ctx, a, depositReq("1", 5))
	wantStatus(t, "before the schedule", status, err, urdr.ReservationUnused, 0, 0)
	for range 2 {
		status, err = f.deposit.ScheduleAt(ctx, a, 0, due, depositReq("1", 5))
		wantStatus(t, "schedule A", status, err, urdr.ReservationScheduled, 1, 1)
	}
	if !status.Due.Equal(due) {
		t.Errorf("due %v, want %v", status.Due, due)
	}
	b, err := f.deposit.NewReservation(ctx, "bonus-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		r          urdr.Reservation
		generation uint64
		due        time.Time
		amount     int64
		want       connect.Code
	}{
		{"another message", a, 0, due, 50, connect.CodeFailedPrecondition},
		{"another time", a, 0, due.Add(time.Minute), 5, connect.CodeFailedPrecondition},
		{"a held name", b, 1, due, 5, connect.CodeAlreadyExists},
		{"a stale generation", b, 0, due, 5, connect.CodeAborted},
	} {
		if _, err := f.deposit.ScheduleAt(ctx, tc.r, tc.generation, tc.due, depositReq("1", tc.amount)); connect.CodeOf(err) != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
	}
	// The name belongs to the command, and so does the reservation.
	if _, err := scheduleNew(ctx, f.withdraw, "bonus-1", due, withdrawReq("1", 5)); err != nil {
		t.Errorf("another command: %v", err)
	}
	_, err = f.withdraw.ScheduleAt(ctx, a, 0, due, withdrawReq("1", 5))
	wantCode(t, err, connect.CodeInvalidArgument)

	// The application stores the reservation, and another process cancels it.
	saved, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	var restored urdr.Reservation
	if err := json.Unmarshal(saved, &restored); err != nil {
		t.Fatal(err)
	}
	other := anotherProcess(f)
	_, err = other.deposit.Unschedule(ctx, restored, depositReq("1", 50))
	wantCode(t, err, connect.CodeFailedPrecondition)
	status, err = other.deposit.Unschedule(ctx, restored, depositReq("1", 5))
	wantStatus(t, "cancel A", status, err, urdr.ReservationCanceled, 2, 2)
	status, err = f.deposit.ScheduleAt(ctx, b, status.Current, due, depositReq("1", 50))
	wantStatus(t, "schedule B", status, err, urdr.ReservationScheduled, 3, 3)
	// However often A is canceled or scheduled again, B stays.
	for range 2 {
		status, err = f.deposit.Unschedule(ctx, a, depositReq("1", 5))
		wantStatus(t, "cancel A again", status, err, urdr.ReservationCanceled, 2, 3)
		status, err = f.deposit.ScheduleAt(ctx, a, 0, due, depositReq("1", 5))
		wantStatus(t, "schedule A again", status, err, urdr.ReservationCanceled, 1, 3)
	}
	status, err = f.deposit.Reserved(ctx, b, depositReq("1", 50))
	wantStatus(t, "look up B", status, err, urdr.ReservationScheduled, 3, 3)
}

func TestUnscheduleCancelsAScheduledCommand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	r, err := scheduleNew(ctx, f.deposit, "bonus-1", time.Now().Add(100*time.Millisecond), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		status, err := f.deposit.Unschedule(ctx, r, depositReq("1", 5))
		wantStatus(t, "cancel", status, err, urdr.ReservationCanceled, 2, 2)
	}
	if got := scheduled(t, f); got != 0 {
		t.Fatalf("scheduled = %d, want 0", got)
	}
	run(t, f.app)
	time.Sleep(300 * time.Millisecond)
	if got := f.balance(t, "1"); got != 0 {
		t.Errorf("balance = %d, want 0: the deposit was cancelled", got)
	}
}

// The request to cancel can arrive before the one to schedule.
func TestACancellationBeforeItsSchedule(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	r, err := f.deposit.NewReservation(ctx, "bonus-1")
	if err != nil {
		t.Fatal(err)
	}
	status, err := f.deposit.Unschedule(ctx, r, depositReq("1", 5))
	wantStatus(t, "cancel", status, err, urdr.ReservationCanceled, 0, 0)
	_, err = f.deposit.ScheduleAt(ctx, r, 0, time.Now(), depositReq("1", 5))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if _, err := scheduleNew(ctx, f.deposit, "bonus-1", time.Now().Add(time.Hour), depositReq("1", 5)); err != nil {
		t.Errorf("another reservation: %v", err)
	}
}

func TestAReservationIsChecked(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	_, err := f.deposit.NewReservation(ctx, "")
	wantCode(t, err, connect.CodeInvalidArgument)
	r, err := f.deposit.NewReservation(ctx, "bonus-1")
	if err != nil {
		t.Fatal(err)
	}
	call := func(r urdr.Reservation) error {
		_, scheduled := f.deposit.ScheduleAt(ctx, r, 0, time.Now(), depositReq("1", 5))
		_, canceled := f.deposit.Unschedule(ctx, r, depositReq("1", 5))
		_, found := f.deposit.Reserved(ctx, r, depositReq("1", 5))
		if connect.CodeOf(scheduled) != connect.CodeOf(canceled) || connect.CodeOf(canceled) != connect.CodeOf(found) {
			t.Errorf("%+v: %v, %v and %v", r, scheduled, canceled, found)
		}
		return scheduled
	}
	wantCode(t, call(urdr.Reservation{}), connect.CodeInvalidArgument)
	other := r
	other.Source = "another"
	wantReason(t, call(other), urdr.ReasonSourceMismatch)
	former := r
	former.Epoch = "former"
	wantReason(t, call(former), urdr.ReasonOutcomeUnknown)
	if got := scheduled(t, f); got != 0 {
		t.Errorf("scheduled = %d, want none", got)
	}
}

// A schedule is its own operation: a command that ran under the reservation's
// name or ID as a command ID does not stand in for it.
func TestAReservationIsNoCommandID(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	r, err := f.deposit.NewReservation(ctx, "bonus-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{r.Name, r.ID} {
		if _, err := f.deposit.Execute(ctx, withID(depositReq("1", 5), id)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.deposit.ScheduleAt(ctx, r, 0, time.Now(), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "the schedule is cleared", func() bool { return scheduled(t, f) == 0 })
	if got := f.balance(t, "1"); got != 15 {
		t.Errorf("balance = %d, want 15", got)
	}
}

// Whether the stream goes before or after a command is scheduled on it, the
// command ends when it is due and holds nothing back.
func TestACommandScheduledOnADeletedStreamEnds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	move := newTransfer(f)
	f.migrate(t)
	for _, id := range []string{"gone", "kept"} {
		if _, err := f.deposit.Execute(ctx, depositReq(id, 5)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := scheduleNew(ctx, f.deposit, "before", time.Now(), depositReq("gone", 1)); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "gone"); err != nil {
		t.Fatal("a scheduled command holds the deletion back:", err)
	}
	if _, err := scheduleNew(ctx, f.deposit, "after", time.Now(), depositReq("gone", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(ctx, move, "both", time.Now(), transferReq("kept", "gone", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(ctx, f.deposit, "other", time.Now(), depositReq("kept", 2)); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "every command ends", func() bool { return scheduled(t, f) == 0 })
	if got := f.balance(t, "kept"); got != 7 {
		t.Errorf("the balance is %d, want 7", got)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("gone", 1)); !cellatomic.IsDeleted(err) {
		t.Errorf("a command on the deleted stream: %v", err)
	}
}
