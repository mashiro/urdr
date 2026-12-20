package urdr_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

// scheduled counts the commands scheduled in the database.
func scheduled(t *testing.T, f *fixture) int {
	if f.cell != nil {
		items, err := cellstate.Schedules(t.Context(), f.cell, store.ScheduleFilter{})
		if err != nil {
			t.Fatal(err)
		}
		return len(items)
	}
	t.Helper()
	var n int
	if err := f.db.QueryRow(t.Context(), `SELECT count(*) FROM urdr_schedule`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestARequestSchedulesACommand(t *testing.T) { accountApps(t, testARequestSchedulesACommand) }
func testARequestSchedulesACommand(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := urdr.WithActor(context.Background(), "user:7")
	f := newFixture(t)
	f.migrate(t)
	run(t, f.app)
	const delay = 300 * time.Millisecond

	scheduledAt := time.Now()
	if err := f.deposit.ScheduleAt(ctx, "bonus-1", scheduledAt.Add(delay), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	// The same id scheduled again keeps the first schedule.
	if err := f.deposit.ScheduleAt(ctx, "bonus-1", scheduledAt.Add(time.Hour), depositReq("1", 50)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the deposit is made", func() bool { return f.balance(t, "1") > 0 })
	if elapsed := time.Since(scheduledAt); elapsed < delay-50*time.Millisecond {
		t.Errorf("the deposit came after %v, before it was due", elapsed)
	}
	if got := f.balance(t, "1"); got != 5 {
		t.Errorf("balance = %d, want 5: the first schedule", got)
	}
	eventually(t, "the schedule is cleared", func() bool { return scheduled(t, f) == 0 })
	// The command ran under the id: sending it with the same id replays it.
	res, err := f.deposit.Execute(ctx, withID(depositReq("1", 5), "bonus-1"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 1 || f.balance(t, "1") != 5 {
		t.Errorf("version, balance = %d, %d; want 1, 5", res.Version, f.balance(t, "1"))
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

func TestUnscheduleCancelsAScheduledCommand(t *testing.T) {
	accountApps(t, testUnscheduleCancelsAScheduledCommand)
}
func testUnscheduleCancelsAScheduledCommand(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	if err := f.deposit.ScheduleAt(ctx, "bonus-1", time.Now().Add(100*time.Millisecond), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	if err := f.deposit.Unschedule(ctx, "bonus-1"); err != nil {
		t.Fatal(err)
	}
	if err := f.deposit.Unschedule(ctx, "bonus-1"); err != nil {
		t.Errorf("unscheduling again: %v, want no error", err)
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

func TestAScheduledCommandNeedsAnID(t *testing.T) { accountApps(t, testAScheduledCommandNeedsAnID) }
func testAScheduledCommandNeedsAnID(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	err := f.deposit.ScheduleAt(context.Background(), "", time.Now(), depositReq("1", 5))
	wantCode(t, err, connect.CodeInvalidArgument)
}

// A command that already ran under an id is not run again by a schedule
// under that id.
func TestASchedulePlayedAfterTheCommandRanIsReplayed(t *testing.T) {
	accountApps(t, testASchedulePlayedAfterTheCommandRanIsReplayed)
}
func testASchedulePlayedAfterTheCommandRanIsReplayed(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, withID(depositReq("1", 5), "bonus-1")); err != nil {
		t.Fatal(err)
	}
	if err := f.deposit.ScheduleAt(ctx, "bonus-1", time.Now(), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "the schedule is cleared", func() bool { return scheduled(t, f) == 0 })
	if got := f.balance(t, "1"); got != 5 {
		t.Errorf("balance = %d, want 5: the deposit was not made twice", got)
	}
}
