package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
)

// A timer's changes by events on different shards are ordered by the
// database's clock, not by the clocks of the processes that appended the
// events: the event appended later wins although its process's clock is an
// hour behind, in whichever order the reactor's shards come to them.
func TestATimerIsOrderedByTheDatabasesClock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _, _ := timerStore(t)
	appendAt := func(at time.Time, not int16) store.Record {
		s.SetClock(func() time.Time { return at })
		for i := 0; ; i++ {
			ref := store.StreamRef{Type: "cart", ID: fmt.Sprintf("%d-%d", not, i)}
			if not >= 0 && store.Shard(ref, s.Shards()) == not {
				continue
			}
			recs, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "a", Data: []byte("x")}}}}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			read, err := s.ReadShardAfter(ctx, recs[0].Shard, recs[0].Seq-1, 1)
			if err != nil || len(read) != 1 {
				t.Fatalf("reading the event: %v, %v", read, err)
			}
			if !read[0].RecordedAt.Equal(at) {
				t.Fatalf("recorded at %v, want the process's %v", read[0].RecordedAt, at)
			}
			return read[0]
		}
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	first := appendAt(now.Add(time.Hour), -1)
	second := appendAt(now, first.Shard)
	for i, order := range [][]store.Record{{first, second}, {second, first}} {
		timer := store.TimerName("mailer", "x.v1.Do", fmt.Sprint(i))
		for _, r := range order {
			key := "first"
			if r.Key() == second.Key() {
				key = "second"
			}
			sc := store.Scheduled{Key: fmt.Sprintf("%s/%d", key, i), Command: "x.v1.Do", Data: []byte("x"), Due: time.Now().Add(time.Hour)}
			err := s.Migrate(ctx, func(ctx context.Context, tx store.Writer) error {
				return s.ChangeTimer(ctx, tx, store.TimerChange{Timer: timer, Key: r.Key(), StoredAt: r.StoredAt, Schedule: &sc})
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		all, err := s.Schedules(ctx, store.ScheduleFilter{})
		if err != nil {
			t.Fatal(err)
		}
		for _, sc := range all {
			if sc.Timer == timer && sc.Key != fmt.Sprintf("second/%d", i) {
				t.Errorf("order %d: the timer is %s's, want the later event's", i, sc.Key)
			}
		}
	}
}
