package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// command is a scheduled command with the key, due at the time.
func command(key string, due time.Time) store.Scheduled {
	return store.Scheduled{Key: key, Command: "x.v1.Do", Data: []byte(key), Due: due}
}

func (e *env) schedule(sc store.Scheduled) {
	e.Helper()
	if err := e.s.Schedule(e.ctx, sc); err != nil {
		e.Fatalf("Schedule: %v", err)
	}
}

// due claims the commands that are due.
func (e *env) due(limit int) []store.Scheduled {
	e.Helper()
	due, _, err := e.s.Due(e.ctx, limit)
	if err != nil {
		e.Fatalf("Due: %v", err)
	}
	return due
}

// schedules returns the scheduled commands the filter names.
func (e *env) schedules(f store.ScheduleFilter) []store.Scheduled {
	e.Helper()
	got, err := e.s.Schedules(e.ctx, f)
	if err != nil {
		e.Fatalf("Schedules: %v", err)
	}
	return got
}

func keys(scs []store.Scheduled) []string {
	out := make([]string, len(scs))
	for i, sc := range scs {
		out[i] = sc.Key
	}
	return out
}

// changeTimer makes a change to a timer, in a transaction of its own.
func (e *env) changeTimer(c store.TimerChange) {
	e.Helper()
	e.inTx(func(ctx context.Context, tx *sql.Tx) error { return e.s.ChangeTimer(ctx, tx, c) })
}

// timers returns the commands scheduled under timers, by timer.
func (e *env) timers() map[string]store.Scheduled {
	e.Helper()
	out := map[string]store.Scheduled{}
	for _, sc := range e.schedules(store.ScheduleFilter{}) {
		if sc.Timer != "" {
			out[sc.Timer] = sc
		}
	}
	return out
}

var timersTests = map[string]func(*env){
	// A scheduled command is kept with what it carries, and a key
	// scheduled again keeps its first schedule.
	"ScheduleKeepsTheFirstOfAKey": func(e *env) {
		at := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		first := store.Scheduled{Key: "k", Command: "x.v1.Do", Data: []byte("first"), Due: at,
			TraceContext: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			Origin:       store.Origin{CausedBy: 7, CorrelationID: "corr", Actor: "app"}}
		e.schedule(first)
		e.schedule(store.Scheduled{Key: "k", Command: "x.v1.Other", Data: []byte("second"), Due: at.Add(time.Hour)})
		got := e.schedules(store.ScheduleFilter{})
		if len(got) != 1 {
			e.Fatalf("schedules = %+v, want one", got)
		}
		if sc := got[0]; sc.Key != "k" || sc.Command != "x.v1.Do" || string(sc.Data) != "first" || !sc.Due.Equal(at) || !sc.Next.Equal(at) ||
			sc.Attempts != 0 || sc.Timer != "" || sc.TraceContext != first.TraceContext || sc.Origin != first.Origin {
			e.Errorf("scheduled = %+v, want the first schedule as it was made", sc)
		}
		if due, next, err := e.s.Due(e.ctx, 10); err != nil || len(due) != 0 || next < 59*time.Minute || next > time.Hour {
			e.Errorf("Due = %+v, next in %v, %v; want nothing due, the next in an hour", due, next, err)
		}
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 0 {
			e.Errorf("Overdue = %d, %v; want 0", n, err)
		}
		if err := e.s.Unschedule(e.ctx, "k"); err != nil {
			e.Fatalf("Unschedule: %v", err)
		}
		if err := e.s.Unschedule(e.ctx, "k"); err != nil {
			e.Errorf("Unschedule of a key not scheduled: %v", err)
		}
		if due, next, err := e.s.Due(e.ctx, 10); err != nil || len(due) != 0 || next >= 0 {
			e.Errorf("Due with nothing scheduled = %+v, next in %v, %v; want a negative next", due, next, err)
		}
	},

	// Due hands out what is due, the earliest first, and claims it: no
	// other process gets it too.
	"DueClaimsWhatItReturns": func(e *env) {
		past := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
		e.schedule(command("later", time.Now().Add(time.Hour)))
		e.schedule(command("b", past.Add(time.Minute)))
		e.schedule(command("a", past))
		e.schedule(command("c", past.Add(2*time.Minute)))
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 3 {
			e.Errorf("Overdue = %d, %v; want 3", n, err)
		}
		first := e.due(2)
		if !slices.Equal(keys(first), []string{"a", "b"}) {
			e.Fatalf("Due(2) = %v, want the two due earliest, a and b", keys(first))
		}
		if sc := first[0]; sc.Command != "x.v1.Do" || string(sc.Data) != "a" || !sc.Due.Equal(past) || sc.Claim.IsZero() || !sc.Claim.After(time.Now()) {
			e.Errorf("due = %+v, want the command with a claim that lasts a while", sc)
		}
		// Another process asking now gets the rest, then nothing.
		other := e.h.Open()
		second, next, err := other.Due(e.ctx, 10)
		if err != nil || !slices.Equal(keys(second), []string{"c"}) {
			e.Fatalf("Due in another process = %v, %v; want only c", keys(second), err)
		}
		if next <= 0 {
			e.Errorf("next due in %v, want when the claims run out", next)
		}
		if again := e.due(10); len(again) != 0 {
			e.Errorf("Due again = %v, want nothing: all are claimed", keys(again))
		}
		// Claimed commands are still overdue: they have not run.
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 3 {
			e.Errorf("Overdue = %d, %v; want 3 while they run", n, err)
		}
		// Done clears one; the others stay scheduled.
		if err := e.s.Done(e.ctx, first[0]); err != nil {
			e.Fatalf("Done: %v", err)
		}
		if got := keys(e.schedules(store.ScheduleFilter{})); len(got) != 3 || slices.Contains(got, "a") {
			e.Errorf("schedules = %v after a ran, want b, c and later", got)
		}
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 2 {
			e.Errorf("Overdue = %d, %v; want 2", n, err)
		}
	},

	// Of the processes asking at once, one gets each due command.
	"ConcurrentDueHandsEachCommandOut": func(e *env) {
		const commands = 40
		past := time.Now().Add(-time.Hour)
		for i := range commands {
			e.schedule(command(fmt.Sprintf("k%02d", i), past))
		}
		var mu sync.Mutex
		got := map[string]int{}
		var wg sync.WaitGroup
		for range 4 {
			s := e.h.Open()
			wg.Go(func() {
				for {
					due, _, err := s.Due(e.ctx, 3)
					if err != nil {
						e.Errorf("Due: %v", err)
						return
					}
					if len(due) == 0 {
						return
					}
					mu.Lock()
					for _, sc := range due {
						got[sc.Key]++
					}
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		// A process that found the others' rows locked may have stopped
		// early: what is left is handed out now.
		for _, sc := range e.due(commands) {
			got[sc.Key]++
		}
		for key, n := range got {
			if n != 1 {
				e.Errorf("%s was handed out %d times", key, n)
			}
		}
		if len(got) != commands {
			e.Errorf("%d commands were handed out, want %d", len(got), commands)
		}
	},

	// A command put off waits a second, then twice as long each time it
	// is put off again, up to an hour, and does not hold up the others.
	"APutOffCommandWaitsAndDoesNotHoldUpTheOthers": func(e *env) {
		past := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
		e.schedule(command("failing", past))
		failing := e.due(10)
		if len(failing) != 1 {
			e.Fatalf("due = %v; want the failing command", keys(failing))
		}
		e.schedule(command("fine", past))
		// putOff puts the command off and checks that it then waits for
		// the delay, by what Due says of the next command then: the
		// delay, less the time since PutOff, both by the database's
		// clock, which the test's may differ from. It returns what was
		// due meanwhile.
		const rounding = time.Millisecond
		attempts := 0
		putOff := func(sc store.Scheduled, delay time.Duration) []store.Scheduled {
			e.Helper()
			before := time.Now()
			if err := e.s.PutOff(e.ctx, sc); err != nil {
				e.Fatalf("PutOff: %v", err)
			}
			due, next, err := e.s.Due(e.ctx, 10)
			if err != nil {
				e.Fatalf("Due: %v", err)
			}
			elapsed := time.Since(before)
			attempts++
			all := e.schedules(store.ScheduleFilter{Command: sc.Command})
			i := slices.IndexFunc(all, func(s store.Scheduled) bool { return s.Key == sc.Key })
			if i < 0 || all[i].Attempts != attempts || !all[i].Due.Equal(past) {
				e.Fatalf("schedules = %+v, want %s put off %d times, due as it was", all, sc.Key, attempts)
			}
			if next < delay-elapsed-rounding || next > delay+rounding {
				e.Errorf("put off %d times, the command is due in %v, %v after it was put off at most; want it to wait %v",
					attempts, next, elapsed, delay)
			}
			return due
		}
		due := putOff(failing[0], time.Second)
		if !slices.Equal(keys(due), []string{"fine"}) {
			e.Fatalf("due = %v, want only the command not put off", keys(due))
		}
		if err := e.s.Done(e.ctx, due[0]); err != nil {
			e.Fatalf("Done: %v", err)
		}
		if e.h.Lapse == nil {
			e.Skip("the adapter's tests cannot make a delay run out (Harness.Lapse)")
		}
		// It is due again once the delay has passed, which the test
		// does not wait for, and waits twice as long each time, until
		// that is more than an hour: from the thirteenth time on it
		// waits an hour.
		for delay := 2 * time.Second; attempts < 15; delay = min(2*delay, time.Hour) {
			e.h.Lapse()
			again := e.due(10)
			if len(again) != 1 || again[0].Key != "failing" {
				e.Fatalf("due = %v, want the put-off command once its delay has passed", keys(again))
			}
			if due := putOff(again[0], delay); len(due) != 0 {
				e.Fatalf("due = %v, want nothing while the command waits", keys(due))
			}
		}
	},

	// A run whose claim ran out, another process having claimed the
	// command since, leaves the command alone when it ends.
	"ARunWhoseClaimRanOutLeavesTheCommandAlone": func(e *env) {
		if e.h.Lapse == nil {
			e.Skip("the adapter's tests cannot make claims run out (Harness.Lapse)")
		}
		e.schedule(command("k", time.Now().Add(-time.Minute)))
		first := e.due(10)
		if len(first) != 1 {
			e.Fatalf("due = %v, want the command", keys(first))
		}
		e.h.Lapse()
		second := e.due(10)
		if len(second) != 1 || second[0].Key != "k" {
			e.Fatalf("due = %v once the claim ran out, want the command again", keys(second))
		}
		if err := e.s.Done(e.ctx, first[0]); err != nil {
			e.Fatal(err)
		}
		if err := e.s.PutOff(e.ctx, first[0]); err != nil {
			e.Fatal(err)
		}
		all := e.schedules(store.ScheduleFilter{})
		if len(all) != 1 || all[0].Attempts != 0 || !all[0].Next.Equal(second[0].Claim) {
			e.Fatalf("schedules = %+v, want the command as the second claim left it", all)
		}
		if err := e.s.Done(e.ctx, second[0]); err != nil {
			e.Fatal(err)
		}
		if all := e.schedules(store.ScheduleFilter{}); len(all) != 0 {
			e.Errorf("the second claim's Done left %v scheduled", keys(all))
		}
	},

	// A run of a command that was canceled and scheduled again under its
	// key meanwhile leaves the new schedule alone.
	"ARunLeavesTheScheduleThatReplacedItAlone": func(e *env) {
		e.schedule(command("k", time.Now().Add(-time.Minute)))
		old := e.due(10)
		if len(old) != 1 {
			e.Fatalf("due = %v, want the command", keys(old))
		}
		if err := e.s.Unschedule(e.ctx, "k"); err != nil {
			e.Fatal(err)
		}
		later := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		e.schedule(command("k", later))
		if err := e.s.PutOff(e.ctx, old[0]); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Done(e.ctx, old[0]); err != nil {
			e.Fatal(err)
		}
		all := e.schedules(store.ScheduleFilter{})
		if len(all) != 1 || all[0].Attempts != 0 || !all[0].Next.Equal(later) {
			e.Errorf("schedules = %+v, want the new schedule due %v, never put off", all, later)
		}
	},

	// The last change to a timer wins, as the reactors read their events:
	// a change from an event read before the last change's is ignored.
	"TheLastTimerChangeWins": func(e *env) {
		const timer = "r/x.v1.Do/t"
		sched := func(key string, due time.Time) *store.Scheduled {
			sc := command(key, due)
			return &sc
		}
		e.changeTimer(store.TimerChange{Timer: timer, Position: 1, Schedule: sched("old", time.Now().Add(-time.Minute))})
		due := e.due(10)
		if len(due) != 1 || due[0].Key != "old" || due[0].Timer != timer {
			e.Fatalf("due = %+v, want the old command under the timer", due)
		}
		// Due already, but not claimed as the old one was.
		later := time.Now().Add(-time.Second).Truncate(time.Millisecond)
		e.changeTimer(store.TimerChange{Timer: timer, Position: 2, Schedule: sched("new", later)})

		// Whether the old run fails and is put off or succeeds and is
		// cleared, it leaves the new command alone.
		if err := e.s.PutOff(e.ctx, due[0]); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Done(e.ctx, due[0]); err != nil {
			e.Fatal(err)
		}
		got := e.timers()[timer]
		if got.Key != "new" || got.Attempts != 0 || !got.Next.Equal(later) {
			e.Errorf("timer = %+v, want the new command due %v, never put off", got, later)
		}

		// Canceled while the new command runs.
		if due = e.due(10); len(due) != 1 || due[0].Key != "new" {
			e.Fatalf("due = %+v; want the new command", due)
		}
		e.changeTimer(store.TimerChange{Timer: timer, Position: 3})
		if err := e.s.PutOff(e.ctx, due[0]); err != nil {
			e.Fatal(err)
		}
		if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
			e.Errorf("scheduled = %v, want the timer canceled", keys(got))
		}
		// A change from the cancellation's event again, or from an earlier
		// one, is ignored: reacting again does not set a timer again.
		for _, p := range []uint64{3, 2} {
			e.changeTimer(store.TimerChange{Timer: timer, Position: p, Schedule: sched("again", later)})
			if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
				e.Errorf("scheduled = %v after a change at %d, want it ignored", keys(got), p)
			}
		}
		// A later event sets it again, and another timer is another.
		e.changeTimer(store.TimerChange{Timer: timer, Position: 4, Schedule: sched("set again", later)})
		e.changeTimer(store.TimerChange{Timer: "r/x.v1.Do/other", Position: 1, Schedule: sched("other", later)})
		if got := e.timers(); len(got) != 2 || got[timer].Key != "set again" || got["r/x.v1.Do/other"].Key != "other" {
			e.Errorf("timers = %+v, want the timer set again and the other one", got)
		}
	},

	// A change to a timer is made with the transaction it is made in.
	"ATimerChangeIsInItsTransaction": func(e *env) {
		sc := command("k", time.Now().Add(time.Hour))
		unlucky := errors.New("unlucky")
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx *sql.Tx) error {
			if err := e.s.ChangeTimer(ctx, tx, store.TimerChange{Timer: "r/x.v1.Do/t", Position: 5, Schedule: &sc}); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Migrate = %v", err)
		}
		if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
			e.Fatalf("scheduled = %v after the transaction failed", keys(got))
		}
		// The change that was rolled back is not the timer's last: an
		// earlier event's change is made.
		e.changeTimer(store.TimerChange{Timer: "r/x.v1.Do/t", Position: 4, Schedule: &sc})
		if got := e.timers(); len(got) != 1 {
			e.Errorf("timers = %+v, want the timer set", got)
		}
	},

	// Of the changes two reactors' transactions make to a timer at once,
	// the one from the later event stays.
	"ConcurrentTimerChangesLeaveTheLast": func(e *env) {
		const timer = "r/x.v1.Do/t"
		const changes = 12
		var wg sync.WaitGroup
		errs := make([]error, changes)
		at := time.Now().Add(time.Hour)
		for i := range changes {
			s := e.h.Open()
			wg.Go(func() {
				sc := command(fmt.Sprintf("k%02d", i+1), at)
				errs[i] = s.Migrate(e.ctx, func(ctx context.Context, tx *sql.Tx) error {
					return s.ChangeTimer(ctx, tx, store.TimerChange{Timer: timer, Position: uint64(i + 1), Schedule: &sc})
				})
			})
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				e.Fatalf("ChangeTimer: %v", err)
			}
		}
		got := e.schedules(store.ScheduleFilter{})
		if len(got) != 1 || got[0].Key != fmt.Sprintf("k%02d", changes) {
			e.Errorf("scheduled = %v, want only the last change's command", keys(got))
		}
	},

	// Schedules lists the scheduled commands, the soonest first, by
	// command and by page, and CancelScheduled records who canceled.
	"SchedulesListsAndCancelScheduledCancels": func(e *env) {
		at := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		for i, key := range []string{"b", "a", "c"} {
			sc := store.Scheduled{Key: key, Command: "x.v1.Do", Data: []byte(key), Due: at.Add(time.Duration(i%2) * time.Minute),
				Origin: store.Origin{CausedBy: 7, CorrelationID: "corr", Actor: "app"}}
			if key == "c" {
				// Due, so that it can be claimed and put off.
				sc.Due = time.Now().Add(-time.Hour).Truncate(time.Millisecond)
			}
			e.schedule(sc)
		}
		e.schedule(store.Scheduled{Key: "d", Command: "x.v1.Other", Data: []byte{}, Due: at})
		claimed := e.due(10)
		if len(claimed) != 1 || claimed[0].Key != "c" {
			e.Fatalf("due = %v, want c", keys(claimed))
		}
		if err := e.s.PutOff(e.ctx, claimed[0]); err != nil {
			e.Fatal(err)
		}

		all := e.schedules(store.ScheduleFilter{})
		// Due at, then by key; c was put off, to later than now.
		if !slices.Equal(keys(all), []string{"c", "b", "d", "a"}) {
			e.Fatalf("schedules = %v, want c (put off), b, d, a", keys(all))
		}
		if c := all[0]; c.Attempts != 1 || !c.Due.Equal(claimed[0].Due) || !c.Next.After(time.Now()) || string(c.Data) != "c" ||
			c.Origin.CausedBy != 7 || c.Origin.CorrelationID != "corr" || c.Origin.Actor != "app" {
			e.Errorf("c = %+v", c)
		}
		if b := all[1]; b.Attempts != 0 || !b.Next.Equal(at) || !b.Due.Equal(at) {
			e.Errorf("b = %+v, want due and next at %v", b, at)
		}
		if got := keys(e.schedules(store.ScheduleFilter{Command: "x.v1.Do", Limit: 2})); !slices.Equal(got, []string{"c", "b"}) {
			e.Errorf("first page of x.v1.Do = %v, want c, b", got)
		}
		if got := keys(e.schedules(store.ScheduleFilter{After: all[1]})); !slices.Equal(got, []string{"d", "a"}) {
			e.Errorf("after b = %v, want d, a", got)
		}

		if err := e.s.CancelScheduled(e.ctx, "b", "ops"); err != nil {
			e.Fatal(err)
		}
		if err := e.s.CancelScheduled(e.ctx, "b", "ops"); !errors.Is(err, store.ErrNotScheduled) {
			e.Errorf("canceling again = %v, want ErrNotScheduled", err)
		}
		if got := keys(e.schedules(store.ScheduleFilter{})); len(got) != 3 {
			e.Errorf("schedules = %v after canceling b", got)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestUnschedule || rs[0].Name != "b" || rs[0].Actor != "ops" ||
			rs[0].State != store.RequestSucceeded {
			e.Errorf("requests = %+v; want the unschedule of b by ops", rs)
		}
	},

	// Schedules lists a reactor's timers, by command and by page.
	"SchedulesListsAReactorsTimersByPage": func(e *env) {
		at := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		for i, sc := range []store.Scheduled{
			{Key: "a", Timer: store.TimerName("mailer", "x.v1.Do", "1"), Command: "x.v1.Do"},
			{Key: "b", Timer: store.TimerName("mailer", "x.v1.Other", "1"), Command: "x.v1.Other"},
			{Key: "c", Timer: store.TimerName("mailer", "x.v1.Do", "2"), Command: "x.v1.Do"},
			{Key: "d", Timer: store.TimerName("mailer2", "x.v1.Do", "1"), Command: "x.v1.Do"},
			{Key: "e", Command: "x.v1.Do"},
			{Key: "f", Timer: store.TimerName("mailer", "x.v1.Do", "3"), Command: "x.v1.Do"},
		} {
			sc.Data, sc.Due = []byte{}, at.Add(time.Duration(i)*time.Minute)
			if sc.Timer == "" {
				e.schedule(sc)
				continue
			}
			e.changeTimer(store.TimerChange{Timer: sc.Timer, Position: 1, Schedule: &sc})
		}
		if got := keys(e.schedules(store.ScheduleFilter{Reactor: "mailer", Command: "x.v1.Do"})); !slices.Equal(got, []string{"a", "c", "f"}) {
			e.Errorf("x.v1.Do of mailer = %v, want a, c, f", got)
		}
		page := e.schedules(store.ScheduleFilter{Reactor: "mailer", Command: "x.v1.Do", Limit: 2})
		if !slices.Equal(keys(page), []string{"a", "c"}) {
			e.Fatalf("first page = %v, want a, c", keys(page))
		}
		if page[0].Timer != store.TimerName("mailer", "x.v1.Do", "1") {
			e.Errorf("a's timer = %q", page[0].Timer)
		}
		if got := keys(e.schedules(store.ScheduleFilter{Reactor: "mailer", Command: "x.v1.Do", Limit: 2, After: page[1]})); !slices.Equal(got, []string{"f"}) {
			e.Errorf("second page = %v, want f", got)
		}
		if got := keys(e.schedules(store.ScheduleFilter{Reactor: "mailer", Limit: 1, After: page[0]})); !slices.Equal(got, []string{"b"}) {
			e.Errorf("mailer after a = %v, want b", got)
		}
	},
}
