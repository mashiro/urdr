//go:build fdb

package foundationdb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// The timer worker needs only the earliest deadlines, even with many
// future commands. Keep the ordered index and the claim in one transaction.
func (t *transaction) removeSchedule(sc store.Scheduled) {
	t.clear(t.key("schedule", sc.Key))
	t.db.Clear(t.key("due", sc.Next.Unix(), sc.Next.Nanosecond(), sc.Key))
}

func (t *transaction) saveSchedule(sc store.Scheduled) {
	t.put(t.key("schedule", sc.Key), sc)
	t.db.Set(t.key("due", sc.Next.Unix(), sc.Next.Nanosecond(), sc.Key), []byte(sc.Key))
}

func (t *transaction) schedule(sc store.Scheduled) {
	sc.Next = sc.Due
	sc.Claim = time.Time{}
	sc.Attempts = 0
	t.saveSchedule(sc)
	t.signal(coord.NoticeScheduled)
}

func (s *localStore) Schedule(ctx context.Context, sc store.Scheduled) error {
	return s.run(ctx, func(t *transaction) error {
		var prior store.Scheduled
		if !t.get(t.key("schedule", sc.Key), &prior) {
			t.schedule(sc)
		}
		return nil
	})
}

func (s *localStore) ChangeTimer(ctx context.Context, w store.Writer, c store.TimerChange) error {
	t := w.(*transaction)
	k := t.key("timer", c.Timer)
	var old store.TimerChange
	if t.get(k, &old) {
		if c.Key.Shard == old.Key.Shard {
			if c.Key.Seq <= old.Key.Seq {
				return nil
			}
		} else if cmp.Or(c.StoredAt.Compare(old.StoredAt), cmp.Compare(c.Key.Shard, old.Key.Shard)) <= 0 {
			return nil
		}
		if old.Schedule != nil {
			sk := t.key("schedule", old.Schedule.Key)
			var sc store.Scheduled
			if t.get(sk, &sc) && sc.Timer == c.Timer {
				t.removeSchedule(sc)
			}
		}
	}
	if c.StoredAt.IsZero() {
		c.StoredAt = time.Now().UTC()
	}
	if c.Schedule != nil {
		sc := *c.Schedule
		sc.Timer = c.Timer
		var prev store.Scheduled
		if t.get(t.key("schedule", sc.Key), &prev) {
			t.removeSchedule(prev)
		}
		t.schedule(sc)
		c.Schedule = &store.Scheduled{Key: sc.Key}
	}
	t.put(k, c)
	return ctx.Err()
}

func scheduleOrder(a, b store.Scheduled) int {
	return cmp.Or(a.Next.Compare(b.Next), cmp.Compare(a.Key, b.Key))
}

func (t *transaction) schedules() []store.Scheduled {
	all := list[store.Scheduled](t, t.key("schedule"))
	slices.SortFunc(all, scheduleOrder)
	return all
}

func (s *localStore) Due(ctx context.Context, n int) (out []store.Scheduled, next time.Duration, err error) {
	if n <= 0 {
		return nil, -1, nil
	}
	err = s.run(ctx, func(t *transaction) error {
		now := time.Now().UTC()
		out = nil
		next = -1
		rows := t.db.GetRange(t.key("due"), fdb.RangeOptions{Limit: n + 1}).GetSliceOrPanic()
		for _, row := range rows {
			var sc store.Scheduled
			if !t.get(t.key("schedule", string(row.Value)), &sc) {
				return errors.New("dangling timer deadline")
			}
			if !sc.Next.After(now) && len(out) < n {
				t.db.Clear(row.Key)
				sc.Claim = now.Add(time.Minute)
				out = append(out, sc)
				sc.Next = sc.Claim
				t.saveSchedule(sc)
			}
			if sc.Next.After(now) && (next < 0 || sc.Next.Sub(now) < next) {
				next = sc.Next.Sub(now)
			}
		}
		return nil
	})
	return
}

func (s *localStore) finish(ctx context.Context, sc store.Scheduled, retry bool) error {
	return s.run(ctx, func(t *transaction) error {
		k := t.key("schedule", sc.Key)
		var cur store.Scheduled
		if sc.Claim.IsZero() || !t.get(k, &cur) || !sc.Claim.Equal(cur.Claim) {
			return nil
		}
		t.removeSchedule(cur)
		if retry {
			cur.Next = time.Now().UTC().Add(min(time.Hour, time.Second<<min(cur.Attempts, 12)))
			cur.Attempts++
			cur.Claim = time.Time{}
			t.saveSchedule(cur)
		}
		return nil
	})
}

func (s *localStore) Done(ctx context.Context, sc store.Scheduled) error {
	return s.finish(ctx, sc, false)
}

func (s *localStore) PutOff(ctx context.Context, sc store.Scheduled) error {
	return s.finish(ctx, sc, true)
}

func (s *localStore) Unschedule(ctx context.Context, key string) error {
	return s.run(ctx, func(t *transaction) error {
		var sc store.Scheduled
		if t.get(t.key("schedule", key), &sc) {
			t.removeSchedule(sc)
		}
		return nil
	})
}

func (s *localStore) CancelScheduled(ctx context.Context, key, actor string) error {
	return s.run(ctx, func(t *transaction) error {
		k := t.key("schedule", key)
		var sc store.Scheduled
		if !t.get(k, &sc) {
			return store.ErrNotScheduled
		}
		t.removeSchedule(sc)
		t.instant(store.RequestUnschedule, key, store.EventKey{}, actor)
		return nil
	})
}

func (s *localStore) Overdue(ctx context.Context) (n int, err error) {
	err = s.run(ctx, func(t *transaction) error {
		n = 0
		for _, sc := range list[store.Scheduled](t, t.key("schedule")) {
			if !sc.Due.After(time.Now()) {
				n++
			}
		}
		return nil
	})
	return
}

func (s *localStore) Schedules(ctx context.Context, f store.ScheduleFilter) (out []store.Scheduled, err error) {
	err = s.run(ctx, func(t *transaction) error {
		out = nil
		for _, sc := range t.schedules() {
			if f.Command != "" && f.Command != sc.Command || f.Reactor != "" && !strings.HasPrefix(sc.Timer, store.TimerPrefix(f.Reactor)) || f.After.Key != "" && scheduleOrder(sc, f.After) <= 0 {
				continue
			}
			out = append(out, sc)
			if len(out) == f.Limit {
				break
			}
		}
		return nil
	})
	return
}
