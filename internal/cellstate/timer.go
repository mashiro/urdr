package cellstate

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Timer retains the last cause after cancellation and completion. Otherwise
// a retry of an older reaction could resurrect a timer.
type Timer struct {
	// Epoch is the one in which the schedule was made. After a restore, a
	// schedule of an earlier epoch never runs: it could have run already.
	Epoch    string           `json:"e,omitempty"`
	Position string           `json:"p,omitempty"`
	Micros   int64            `json:"t,omitempty"`
	Schedule *store.Scheduled `json:"s,omitempty"`
}

// TimerPrefix starts the key of every timer.
const TimerPrefix = "timer/"

const duePrefix = "due/"

// TimerShard keeps the timer and its ordered due index on one shard.
func TimerShard(c Storage, key string) int {
	return store.Shard(store.StreamRef{Type: "timer", ID: key}, c.Shards())
}

// DueQueue is the prefix of the timers of an epoch in order of their next
// attempt.
func DueQueue(epoch string) string { return duePrefix + epoch + "/" }

func dueKey(epoch, key string, next time.Time) string {
	return fmt.Sprintf("%s%020d/%s", DueQueue(epoch), max(int64(0), next.UnixMicro()), key)
}

// parseDue splits a due index entry of an epoch.
func parseDue(epoch, due string) (stamp, key string, ok bool) {
	rest, ours := strings.CutPrefix(due, DueQueue(epoch))
	stamp, key, ok = strings.Cut(rest, "/")
	return stamp, key, ours && ok
}

// NextAttempt returns the first time a due index entry can be claimed.
// A malformed deadline forces a read instead of suppressing work.
func NextAttempt(epoch, due string) time.Time {
	stamp, _, ok := parseDue(epoch, due)
	micros, err := strconv.ParseInt(stamp, 10, 64)
	if !ok || err != nil {
		return time.Time{}
	}
	return time.UnixMicro(micros)
}

// WriteTimer conditionally updates a timer and its due index together.
func WriteTimer(ctx context.Context, c Storage, j int, key string, n int64, old, next Timer, changes ...*v.StateChange) error {
	if next.Schedule == nil && next.Position == "" {
		changes = append(changes, Delete(key, n))
	} else {
		changes = append(changes, Put(key, next, n))
	}
	if old.Schedule != nil {
		changes = append(changes, Delete(dueKey(old.Epoch, key, old.Schedule.Next), Any))
	}
	if next.Schedule != nil {
		changes = append(changes, Put(dueKey(next.Epoch, key, next.Schedule.Next), next.Schedule.Due.UnixMicro(), Any))
	}
	return Apply(ctx, c, j, changes...)
}

// ChangeTimer orders a reaction's changes by log position within a shard,
// then by recorded time and opaque position across shards.
func ChangeTimer(ctx context.Context, c Storage, name, pos string, at time.Time, sc *store.Scheduled) error {
	key := "timer/" + name
	j := TimerShard(c, key)
	if sc != nil {
		sc.Next = sc.Due
		sc.Timer = name
	}
	next := Timer{Epoch: c.Epoch(), Position: pos, Micros: at.UnixMicro(), Schedule: sc}
	for {
		var old Timer
		n, err := Get(ctx, c, j, key, &old)
		if err != nil {
			return err
		}
		if n != 0 {
			if cmp, ok := c.ComparePositions(pos, old.Position); ok {
				if cmp <= 0 {
					return nil
				}
			} else if next.Micros < old.Micros || next.Micros == old.Micros && pos <= old.Position {
				return nil
			}
		}
		err = WriteTimer(ctx, c, j, key, n, old, next)
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
}

// Schedule records a schedule for an application command ID. When the ID
// already holds one, it returns nil if that is the same command with the same target rules at the same
// time, and store.ErrScheduled if not. An ID with a schedule from before a
// restore is refused, because that one never runs. It reads only in that case.
func Schedule(ctx context.Context, c Storage, sc store.Scheduled) error {
	key := "timer//" + sc.Key
	j := TimerShard(c, key)
	sc.Next = sc.Due
	var n int64
	for {
		err := WriteTimer(ctx, c, j, key, n, Timer{}, Timer{Epoch: c.Epoch(), Schedule: &sc})
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
		var old Timer
		if n, err = Get(ctx, c, j, key, &old); err != nil {
			return err
		}
		if held := old.Schedule; held != nil {
			if old.Epoch != c.Epoch() {
				return connect.NewError(connect.CodeFailedPrecondition, "the ID has a schedule from before the database was restored: cancel it first")
			}
			if held.Command == sc.Command && held.Due.Equal(sc.Due) && bytes.Equal(held.Data, sc.Data) && held.TargetRules == sc.TargetRules {
				return nil
			}
			return store.ErrScheduled
		}
		// It ran or was canceled since the write: try again.
	}
}

// Cancel removes a schedule only while it still names the requested command.
func Cancel(ctx context.Context, c Storage, sc store.Scheduled) error { return cancel(ctx, c, sc, nil) }

// CancelScheduled records an operator cancellation alongside the timer.
func CancelScheduled(ctx context.Context, c Storage, key, actor string) error {
	schedules, err := Schedules(ctx, c, store.ScheduleFilter{})
	if err != nil {
		return err
	}
	for _, sc := range schedules {
		if sc.Key == key {
			return cancel(ctx, c, sc, &actor)
		}
	}
	return store.ErrNotScheduled
}

func cancel(ctx context.Context, c Storage, sc store.Scheduled, actor *string) error {
	key := "timer/" + sc.Timer
	if sc.Timer == "" {
		key = "timer//" + sc.Key
	}
	j := TimerShard(c, key)
	for {
		var old Timer
		n, err := Get(ctx, c, j, key, &old)
		if err != nil {
			return err
		}
		if old.Schedule == nil || old.Schedule.Key != sc.Key {
			return store.ErrNotScheduled
		}
		next := old
		next.Schedule = nil
		var audit []*v.StateChange
		if actor != nil {
			audit = append(audit, unscheduleAudit(j, sc.Key, *actor))
		}
		err = WriteTimer(ctx, c, j, key, n, old, next, audit...)
		if connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
}

// CountSchedules counts the schedules among state entries.
func CountSchedules(entries []*v.StateEntry) (int, error) {
	n := 0
	for _, e := range entries {
		var timer Timer
		if !strings.HasPrefix(e.GetKey(), TimerPrefix) {
			continue
		}
		if err := Decode(e, &timer); err != nil {
			return 0, err
		}
		if timer.Schedule != nil {
			n++
		}
	}
	return n, nil
}

// Schedules lists live entries by next attempt and key, excluding markers.
func Schedules(ctx context.Context, c Storage, f store.ScheduleFilter) ([]store.Scheduled, error) {
	var out []store.Scheduled
	for j := range c.Shards() {
		err := Walk(ctx, c, j, TimerPrefix, func(e *v.StateEntry) error {
			var timer Timer
			if err := Decode(e, &timer); err != nil {
				return err
			}
			sc := timer.Schedule
			if sc == nil || f.Command != "" && sc.Command != f.Command || f.Reactor != "" && !strings.HasPrefix(sc.Timer, store.TimerPrefix(f.Reactor)) {
				return nil
			}
			if f.After.Key != "" && (sc.Next.Before(f.After.Next) || sc.Next.Equal(f.After.Next) && sc.Key <= f.After.Key) {
				return nil
			}
			sc.Held = timer.Epoch != c.Epoch()
			out = append(out, *sc)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(out, func(a, b store.Scheduled) int {
		if n := a.Next.Compare(b.Next); n != 0 {
			return n
		}
		return strings.Compare(a.Key, b.Key)
	})
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

// FireDue leases each ready timer before dispatch and conditionally clears
// or backs it off. A concurrent replacement always wins over completion.
func FireDue(ctx context.Context, c Storage, j int, poller string, observe func(int), fire func(store.Scheduled) bool) error {
	entries, err := scan(ctx, c, j, DueQueue(c.Epoch()), "", 100, poller)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		observe(0)
		return nil
	}
	end := dueKey(c.Epoch(), "~", time.Now())
	ready := 0
	for ready < len(entries) && entries[ready].GetKey() <= end {
		ready++
	}
	observe(ready)
	for _, e := range entries[:ready] {
		_, key, ok := parseDue(c.Epoch(), e.GetKey())
		if !ok {
			return connect.NewError(connect.CodeDataLoss, "invalid due index")
		}
		var old Timer
		n, err := Get(ctx, c, j, key, &old)
		if err != nil {
			return err
		}
		if old.Schedule == nil || dueKey(old.Epoch, key, old.Schedule.Next) != e.GetKey() {
			continue
		}
		sc := *old.Schedule
		sc.Claim = time.Now().UTC().Add(time.Minute)
		sc.Next = sc.Claim
		claim := old
		claim.Schedule = &sc
		err = WriteTimer(ctx, c, j, key, n, old, claim)
		if connect.CodeOf(err) == connect.CodeAborted {
			continue
		}
		if err != nil {
			return err
		}
		next := claim
		if fire(sc) {
			next.Schedule = nil
		} else {
			retry := sc
			retry.Next = time.Now().UTC().Add(min(time.Second<<min(sc.Attempts, 12), time.Hour))
			retry.Attempts++
			retry.Claim = time.Time{}
			next.Schedule = &retry
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = WriteTimer(ctx, c, j, key, n+1, claim, next)
		if err != nil && connect.CodeOf(err) != connect.CodeAborted {
			return err
		}
	}
	return nil
}

// Overdue counts commands past the original due time, including commands
// currently leased or waiting for their next retry. It leaves out those from
// before a restore, which never run.
func Overdue(ctx context.Context, c Storage, j int, now time.Time) (int, error) {
	count := 0
	err := Walk(ctx, c, j, DueQueue(c.Epoch()), func(e *v.StateEntry) error {
		var micros int64
		if err := Decode(e, &micros); err != nil {
			return err
		}
		if micros <= now.UnixMicro() {
			count++
		}
		return nil
	})
	return count, err
}
