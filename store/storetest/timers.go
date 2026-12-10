package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// command is a scheduled command with key, due at due.
func command(key string, due time.Time) store.Scheduled {
	return store.Scheduled{Key: key, Command: "x.v1.Do", Data: []byte(key), Due: due}
}

func (e *env) schedule(sc store.Scheduled) {
	e.Helper()
	if err := e.s.Schedule(e.ctx, sc); err != nil {
		e.Fatalf("Schedule: %v", err)
	}
}

func (e *env) due(limit int) []store.Scheduled {
	e.Helper()
	due, _, err := e.s.Due(e.ctx, limit)
	if err != nil {
		e.Fatalf("Due: %v", err)
	}
	return due
}

func (e *env) schedules(f store.ScheduleFilter) []store.Scheduled {
	e.Helper()
	got, err := e.s.Schedules(e.ctx, f)
	if err != nil {
		e.Fatalf("Schedules: %v", err)
	}
	return got
}

func schedKeys(scs []store.Scheduled) []string {
	out := make([]string, len(scs))
	for i, sc := range scs {
		out[i] = sc.Key
	}
	return out
}

func (e *env) changeTimer(c store.TimerChange) {
	e.Helper()
	e.inTx(func(ctx context.Context, tx store.Tx) error { return e.s.ChangeTimer(ctx, tx, c) })
}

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
	// A scheduled command keeps its metadata and duplicate keys keep the first schedule.
	"ScheduleKeepsTheFirstOfAKey": func(e *env) {
		at := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		first := store.Scheduled{
			Key: "k", Command: "x.v1.Do", Data: []byte("first"), Due: at,
			TraceContext: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			Origin:       store.Origin{CausedBy: store.EventKey{Shard: 0, Seq: 7}, CorrelationID: "corr", Actor: "app"},
		}
		e.schedule(first)
		e.schedule(store.Scheduled{Key: "k", Command: "x.v1.Other", Data: []byte("second"), Due: at.Add(time.Hour)})
		got := e.schedules(store.ScheduleFilter{})
		if len(got) != 1 {
			e.Fatalf("Schedules = %+v, want 1", got)
		}
		if sc := got[0]; sc.Key != "k" || sc.Command != "x.v1.Do" || string(sc.Data) != "first" || !sc.Due.Equal(at) || !sc.Next.Equal(at) ||
			sc.Attempts != 0 || sc.Timer != "" || sc.TraceContext != first.TraceContext || sc.Origin != first.Origin {
			e.Errorf("scheduled = %+v, want %+v", sc, first)
		}
		// Due uses the database clock; allow the same one-minute tolerance on
		// either side of the application clock used to schedule this command.
		if due, next, err := e.s.Due(e.ctx, 10); err != nil || len(due) != 0 || next < 59*time.Minute || next > 61*time.Minute {
			e.Errorf("Due = %+v, next %v, %v; want none due, next ~1h", due, next, err)
		}
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 0 {
			e.Errorf("Overdue = %d, %v; want 0", n, err)
		}
		if err := e.s.Unschedule(e.ctx, "k"); err != nil {
			e.Fatalf("Unschedule: %v", err)
		}
		if err := e.s.Unschedule(e.ctx, "k"); err != nil {
			e.Errorf("Unschedule(missing): %v", err)
		}
		if due, next, err := e.s.Due(e.ctx, 10); err != nil || len(due) != 0 || next >= 0 {
			e.Errorf("Due(empty) = %+v, next %v, %v; want negative next", due, next, err)
		}
	},

	// Due claims due commands soonest first so no other process claims them.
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
		if !slices.Equal(schedKeys(first), []string{"a", "b"}) {
			e.Fatalf("Due(2) = %v, want [a b]", schedKeys(first))
		}
		if sc := first[0]; sc.Command != "x.v1.Do" || string(sc.Data) != "a" || !sc.Due.Equal(past) || sc.Claim.IsZero() || !sc.Claim.After(time.Now()) {
			e.Errorf("due[0] = %+v, want claim in the future", sc)
		}
		other := e.h.Open()
		second, next, err := other.Due(e.ctx, 10)
		if err != nil || !slices.Equal(schedKeys(second), []string{"c"}) {
			e.Fatalf("Due in other process = %v, %v; want [c]", schedKeys(second), err)
		}
		if next <= 0 {
			e.Errorf("next = %v, want > 0", next)
		}
		if again := e.due(10); len(again) != 0 {
			e.Errorf("Due again = %v, want empty", schedKeys(again))
		}
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 3 {
			e.Errorf("Overdue while claimed = %d, %v; want 3", n, err)
		}
		if err := e.s.Done(e.ctx, first[0]); err != nil {
			e.Fatalf("Done: %v", err)
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{})); len(got) != 3 || slices.Contains(got, "a") {
			e.Errorf("Schedules after Done(a) = %v", got)
		}
		if n, err := e.s.Overdue(e.ctx); err != nil || n != 2 {
			e.Errorf("Overdue = %d, %v; want 2", n, err)
		}
	},

	// Concurrent Due calls hand each due command to exactly one process.
	"ConcurrentDueHandsEachCommandOut": func(e *env) {
		const commands = 32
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
		for _, sc := range e.due(commands) {
			got[sc.Key]++
		}
		for key, n := range got {
			if n != 1 {
				e.Errorf("%s claimed %d times", key, n)
			}
		}
		if len(got) != commands {
			e.Errorf("%d commands claimed, want %d", len(got), commands)
		}
	},

	// PutOff delays with exponential backoff (1s..1h) without blocking others.
	"APutOffCommandWaitsAndDoesNotHoldUpTheOthers": func(e *env) {
		past := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
		e.schedule(command("failing", past))
		failing := e.due(10)
		if len(failing) != 1 {
			e.Fatalf("due = %v, want [failing]", schedKeys(failing))
		}
		e.schedule(command("fine", past))
		const rounding = 5 * time.Millisecond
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
				e.Fatalf("Schedules = %+v, want %s attempts=%d", all, sc.Key, attempts)
			}
			if next < delay-elapsed-rounding || next > delay+rounding {
				e.Errorf("attempt %d: next in %v (elapsed %v), want ~%v", attempts, next, elapsed, delay)
			}
			return due
		}
		due := putOff(failing[0], time.Second)
		if !slices.Equal(schedKeys(due), []string{"fine"}) {
			e.Fatalf("due = %v, want [fine]", schedKeys(due))
		}
		if err := e.s.Done(e.ctx, due[0]); err != nil {
			e.Fatalf("Done: %v", err)
		}
		if e.h.Lapse == nil {
			e.Skip("Harness.Lapse not configured")
		}
		for delay := 2 * time.Second; attempts < 15; delay = min(2*delay, time.Hour) {
			e.h.Lapse()
			again := e.due(10)
			if len(again) != 1 || again[0].Key != "failing" {
				e.Fatalf("due after Lapse = %v, want [failing]", schedKeys(again))
			}
			if due := putOff(again[0], delay); len(due) != 0 {
				e.Fatalf("due while waiting = %v, want empty", schedKeys(due))
			}
		}
	},

	// A stale claim cannot Done or PutOff a command reclaimed by another process.
	"ARunWhoseClaimRanOutLeavesTheCommandAlone": func(e *env) {
		if e.h.Lapse == nil {
			e.Skip("Harness.Lapse not configured")
		}
		e.schedule(command("k", time.Now().Add(-time.Minute)))
		first := e.due(10)
		if len(first) != 1 {
			e.Fatalf("due = %v, want [k]", schedKeys(first))
		}
		e.h.Lapse()
		second := e.due(10)
		if len(second) != 1 || second[0].Key != "k" {
			e.Fatalf("due after Lapse = %v, want [k]", schedKeys(second))
		}
		if err := e.s.Done(e.ctx, first[0]); err != nil {
			e.Fatal(err)
		}
		if err := e.s.PutOff(e.ctx, first[0]); err != nil {
			e.Fatal(err)
		}
		all := e.schedules(store.ScheduleFilter{})
		if len(all) != 1 || all[0].Attempts != 0 || !all[0].Next.Equal(second[0].Claim) {
			e.Fatalf("Schedules = %+v, want second claim intact", all)
		}
		if err := e.s.Done(e.ctx, second[0]); err != nil {
			e.Fatal(err)
		}
		if all := e.schedules(store.ScheduleFilter{}); len(all) != 0 {
			e.Errorf("Schedules after second Done = %v, want empty", schedKeys(all))
		}
	},

	// A stale run leaves a rescheduled command with the same key alone.
	"ARunLeavesTheScheduleThatReplacedItAlone": func(e *env) {
		e.schedule(command("k", time.Now().Add(-time.Minute)))
		old := e.due(10)
		if len(old) != 1 {
			e.Fatalf("due = %v", schedKeys(old))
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
			e.Errorf("Schedules = %+v, want new schedule due %v", all, later)
		}
	},

	// The latest TimerChange (by same-shard seq or cross-shard RecordedAt) wins
	// for reset, keep, and cancel; older/repeat changes are ignored.
	"TheLastTimerChangeWins": func(e *env) {
		const timer = "r/x.v1.Do/t"
		t0 := time.Now().UTC().Truncate(time.Millisecond)
		sched := func(key string, due time.Time) *store.Scheduled {
			sc := command(key, due)
			return &sc
		}
		e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 0, Seq: 1}, RecordedAt: t0, Schedule: sched("old", time.Now().Add(-time.Minute))})
		due := e.due(10)
		if len(due) != 1 || due[0].Key != "old" || due[0].Timer != timer {
			e.Fatalf("due = %+v, want old under timer", due)
		}
		// Reset by seq 2 on same shard replaces old even while old is claimed.
		later := time.Now().Add(-time.Second).Truncate(time.Millisecond)
		e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 0, Seq: 2}, RecordedAt: t0.Add(time.Second), Schedule: sched("new", later)})
		if err := e.s.PutOff(e.ctx, due[0]); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Done(e.ctx, due[0]); err != nil {
			e.Fatal(err)
		}
		got := e.timers()[timer]
		if got.Key != "new" || got.Attempts != 0 || !got.Next.Equal(later) {
			e.Errorf("timer = %+v, want new due %v", got, later)
		}

		// Canceled by seq 3 while new is claimed.
		if due = e.due(10); len(due) != 1 || due[0].Key != "new" {
			e.Fatalf("due = %+v, want new", due)
		}
		e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 0, Seq: 3}, RecordedAt: t0.Add(2 * time.Second)})
		if err := e.s.PutOff(e.ctx, due[0]); err != nil {
			e.Fatal(err)
		}
		if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
			e.Errorf("Schedules after cancel = %v, want empty", schedKeys(got))
		}
		// Replay of seq 3 or seq 2 is ignored.
		for _, seq := range []uint64{3, 2} {
			e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 0, Seq: seq}, RecordedAt: t0.Add(2 * time.Second), Schedule: sched("again", later)})
			if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
				e.Errorf("Schedules after stale seq %d = %v, want empty", seq, schedKeys(got))
			}
		}
		// Cross-shard event with earlier RecordedAt is ignored; later RecordedAt wins.
		if e.s.Shards() > 1 {
			e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 1, Seq: 99}, RecordedAt: t0.Add(time.Second), Schedule: sched("stale-cross", later)})
			if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
				e.Errorf("stale cross-shard change applied: %v", schedKeys(got))
			}
			e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 1, Seq: 1}, RecordedAt: t0.Add(3 * time.Second), Schedule: sched("cross-win", later)})
			if got := e.timers(); got[timer].Key != "cross-win" {
				e.Errorf("cross-shard newer change did not win: %+v", got)
			}
		}
		// Later seq on same shard (or newer timestamp) sets again; another timer is independent.
		e.changeTimer(store.TimerChange{Timer: timer, Key: store.EventKey{Shard: 0, Seq: 4}, RecordedAt: t0.Add(4 * time.Second), Schedule: sched("set again", later)})
		e.changeTimer(store.TimerChange{Timer: "r/x.v1.Do/other", Key: store.EventKey{Shard: 0, Seq: 1}, RecordedAt: t0, Schedule: sched("other", later)})
		if got := e.timers(); len(got) != 2 || got[timer].Key != "set again" || got["r/x.v1.Do/other"].Key != "other" {
			e.Errorf("timers = %+v, want both timers", got)
		}
	},

	// ChangeTimer rolls back with its transaction.
	"ATimerChangeIsInItsTransaction": func(e *env) {
		sc := command("k", time.Now().Add(time.Hour))
		unlucky := errors.New("unlucky")
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
			if err := e.s.ChangeTimer(ctx, tx, store.TimerChange{Timer: "r/x.v1.Do/t", Key: store.EventKey{Shard: 0, Seq: 5}, Schedule: &sc}); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Migrate = %v, want unlucky", err)
		}
		if got := e.schedules(store.ScheduleFilter{}); len(got) != 0 {
			e.Fatalf("Schedules after rollback = %v", schedKeys(got))
		}
		e.changeTimer(store.TimerChange{Timer: "r/x.v1.Do/t", Key: store.EventKey{Shard: 0, Seq: 4}, Schedule: &sc})
		if got := e.timers(); len(got) != 1 {
			e.Errorf("timers = %+v, want 1", got)
		}
	},

	// Concurrent ChangeTimer transactions leave the highest-seq event's change.
	"ConcurrentTimerChangesLeaveTheLast": func(e *env) {
		const timer = "r/x.v1.Do/t"
		const changes = 10
		var wg sync.WaitGroup
		errs := make([]error, changes)
		at := time.Now().Add(time.Hour)
		t0 := time.Now().UTC()
		for i := range changes {
			s := e.h.Open()
			wg.Go(func() {
				sc := command(fmt.Sprintf("k%02d", i+1), at)
				errs[i] = s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
					return s.ChangeTimer(ctx, tx, store.TimerChange{
						Timer:      timer,
						Key:        store.EventKey{Shard: 0, Seq: uint64(i + 1)},
						RecordedAt: t0.Add(time.Duration(i) * time.Millisecond),
						Schedule:   &sc,
					})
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
			e.Errorf("Schedules = %v, want [k%02d]", schedKeys(got), changes)
		}
	},

	// Schedules lists soonest first by command and page, and CancelScheduled records RequestUnschedule.
	"SchedulesListsAndCancelScheduledCancels": func(e *env) {
		at := time.Now().Add(time.Hour).Truncate(time.Millisecond)
		causedBy := store.EventKey{Shard: 0, Seq: 7}
		for i, key := range []string{"b", "a", "c"} {
			sc := store.Scheduled{
				Key: key, Command: "x.v1.Do", Data: []byte(key), Due: at.Add(time.Duration(i%2) * time.Minute),
				Origin: store.Origin{CausedBy: causedBy, CorrelationID: "corr", Actor: "app"},
			}
			if key == "c" {
				sc.Due = time.Now().Add(-time.Hour).Truncate(time.Millisecond)
			}
			e.schedule(sc)
		}
		e.schedule(store.Scheduled{Key: "d", Command: "x.v1.Other", Data: []byte{}, Due: at})
		claimed := e.due(10)
		if len(claimed) != 1 || claimed[0].Key != "c" {
			e.Fatalf("due = %v, want [c]", schedKeys(claimed))
		}
		if err := e.s.PutOff(e.ctx, claimed[0]); err != nil {
			e.Fatal(err)
		}

		all := e.schedules(store.ScheduleFilter{})
		if !slices.Equal(schedKeys(all), []string{"c", "b", "d", "a"}) {
			e.Fatalf("Schedules = %v, want [c b d a]", schedKeys(all))
		}
		if c := all[0]; c.Attempts != 1 || !c.Due.Equal(claimed[0].Due) || !c.Next.After(time.Now()) || string(c.Data) != "c" ||
			c.Origin.CausedBy != causedBy || c.Origin.CorrelationID != "corr" || c.Origin.Actor != "app" {
			e.Errorf("c = %+v", c)
		}
		if b := all[1]; b.Attempts != 0 || !b.Next.Equal(at) || !b.Due.Equal(at) {
			e.Errorf("b = %+v, want due and next at %v", b, at)
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{Command: "x.v1.Do", Limit: 2})); !slices.Equal(got, []string{"c", "b"}) {
			e.Errorf("first page of x.v1.Do = %v, want [c b]", got)
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{After: all[1]})); !slices.Equal(got, []string{"d", "a"}) {
			e.Errorf("after b = %v, want [d a]", got)
		}

		if err := e.s.CancelScheduled(e.ctx, "b", "ops"); err != nil {
			e.Fatal(err)
		}
		if err := e.s.CancelScheduled(e.ctx, "b", "ops"); !errors.Is(err, store.ErrNotScheduled) {
			e.Errorf("CancelScheduled again = %v, want ErrNotScheduled", err)
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{})); len(got) != 3 {
			e.Errorf("Schedules after cancel = %v", got)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestUnschedule || rs[0].Name != "b" || rs[0].Actor != "ops" ||
			rs[0].State != store.RequestSucceeded {
			e.Errorf("Requests = %+v; want RequestUnschedule of b by ops", rs)
		}
	},

	// Schedules filters reactor timers cleanly by Reactor, Command, and page.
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
			e.changeTimer(store.TimerChange{Timer: sc.Timer, Key: store.EventKey{Shard: 0, Seq: 1}, Schedule: &sc})
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{Reactor: "mailer", Command: "x.v1.Do"})); !slices.Equal(got, []string{"a", "c", "f"}) {
			e.Errorf("x.v1.Do of mailer = %v, want [a c f]", got)
		}
		page := e.schedules(store.ScheduleFilter{Reactor: "mailer", Command: "x.v1.Do", Limit: 2})
		if !slices.Equal(schedKeys(page), []string{"a", "c"}) {
			e.Fatalf("first page = %v, want [a c]", schedKeys(page))
		}
		if page[0].Timer != store.TimerName("mailer", "x.v1.Do", "1") {
			e.Errorf("a's timer = %q", page[0].Timer)
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{Reactor: "mailer", Command: "x.v1.Do", Limit: 2, After: page[1]})); !slices.Equal(got, []string{"f"}) {
			e.Errorf("second page = %v, want [f]", got)
		}
		if got := schedKeys(e.schedules(store.ScheduleFilter{Reactor: "mailer", Limit: 1, After: page[0]})); !slices.Equal(got, []string{"b"}) {
			e.Errorf("mailer after a = %v, want [b]", got)
		}
	},
}
