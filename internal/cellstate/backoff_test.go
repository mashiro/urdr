package cellstate

import (
	"math"
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestBackoffDoublesAndSpreads(t *testing.T) {
	for _, tc := range []struct {
		failures   int
		limit, min time.Duration
	}{
		{1, 0, 100 * time.Millisecond},
		{2, 0, 200 * time.Millisecond},
		{9, 0, 25600 * time.Millisecond},
		{10, 0, 30 * time.Second},
		{math.MaxInt, 0, 30 * time.Second},
		{5, time.Second, time.Second},
		{1, 10 * time.Millisecond, 10 * time.Millisecond},
		{math.MaxInt, math.MaxInt64 / 4, math.MaxInt64 / 4},
	} {
		low, high := time.Duration(math.MaxInt64), time.Duration(0)
		for range 2000 {
			d := Backoff(tc.failures, tc.limit)
			low, high = min(low, d), max(high, d)
		}
		if low < tc.min || high > tc.min+tc.min/5 {
			t.Errorf("Backoff(%d, %v) = %v to %v, want %v and up to a fifth more", tc.failures, tc.limit, low, high, tc.min)
		}
		if high-low < tc.min/10 {
			t.Errorf("Backoff(%d, %v) is always about %v", tc.failures, tc.limit, low)
		}
	}
}

func TestAWaitingEventIsCheckedInTime(t *testing.T) {
	for checks := range 100 {
		if d := waitBackoff(checks + 1); d > maxWait {
			t.Fatalf("check %d comes after %v, want at most %v", checks+1, d, maxWait)
		}
	}
}

// However often former releases have refused a scheduled command, one of the later
// release gets it soon.
func TestAScheduledCommandOfALaterReleaseIsTriedSoon(t *testing.T) {
	if got := RanElsewhere.pause(100); got > 2*time.Second {
		t.Errorf("the next try comes after %v", got)
	}
	if got := RanFailed.pause(100); got != time.Hour {
		t.Errorf("a failed command is tried after %v", got)
	}
}

// Only a worker that knows the event gets what waits for one, except when the event is of
// another stream.
func TestAnEventWaitsForAWorkerThatKnowsIt(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	const needs = "order/7"
	for name, c := range map[string]struct {
		event   v.ParkedEvent_builder
		skipped bool
		knows   []string
		after   time.Duration
		waiting int
		no      bool
	}{
		"unknown":                  {event: v.ParkedEvent_builder{Needs: needs}, after: 1000 * time.Hour, no: true},
		"another event":            {event: v.ParkedEvent_builder{Needs: needs}, knows: []string{"order/8"}, after: time.Hour, no: true},
		"known":                    {event: v.ParkedEvent_builder{Needs: needs}, knows: []string{"order/6", needs}},
		"elsewhere, known":         {event: v.ParkedEvent_builder{Needs: needs, Elsewhere: true}, knows: []string{needs}},
		"elsewhere, before a time": {event: v.ParkedEvent_builder{Needs: needs, Elsewhere: true}, after: elsewherePause - 1, no: true},
		"elsewhere, after it":      {event: v.ParkedEvent_builder{Needs: needs, Elsewhere: true}, after: elsewherePause},
		"elsewhere, among many":    {event: v.ParkedEvent_builder{Needs: needs, Elsewhere: true}, waiting: 1000, after: 1000*elsewhereSpace - 1, no: true},
		"elsewhere, after many":    {event: v.ParkedEvent_builder{Needs: needs, Elsewhere: true}, waiting: 1000, after: 1000 * elsewhereSpace},
		"skipped":                  {event: v.ParkedEvent_builder{Needs: needs}, skipped: true},
	} {
		t.Run(name, func(t *testing.T) {
			c.event.Position, c.event.Waiting = "p", true
			read := func(string) (*v.ClusterRecord, error) {
				return v.ClusterRecord_builder{StreamType: "order", StreamId: "1", Version: 1, Event: &v.DecidedEvent{}}.Build(), nil
			}
			f, err := (Settlement{Now: now, Generation: 1, Needs: map[string]int{needs: c.waiting, "order/8/other": 5000}}).failure(read, Failure{}, c.event.Build())
			if err != nil {
				t.Fatal(err)
			}
			if c.skipped {
				f.markSkipped("operator")
			}
			for _, key := range []string{ParkedKey("mail", f.Stream), Failing("mail")} {
				entry := v.StateEntry_builder{Key: key, Version: 1, Value: Put(key, f, Any).GetValue()}.Build()
				changes, err := DeliveryChanges(nil, map[string]*v.StateEntry{key: entry})
				if err != nil {
					t.Fatal(err)
				}
				lane := changes["mail"].Apply(Lane{}, now)
				at := now.Add(c.after)
				if key == Failing("mail") {
					if fresh, _ := lane.Ready(true, at, c.knows); fresh == c.no {
						t.Errorf("the shard goes on: %v", fresh)
					}
					continue
				}
				index := Index(nil).Change(changes["mail"])
				lane.RetryAt = index.RetryAt(1, now)
				if _, retry := lane.Ready(false, at, c.knows); retry == c.no {
					t.Errorf("the lane is due: %v", retry)
				}
				if due, err := Retry(c.knows, 1, at, index.First); err != nil || (len(due) == 0) != c.no {
					t.Errorf("due: %v %v", due, err)
				}
			}
		})
	}
}

// An event that waits between two failures goes on with the ones before. The time that
// it waited is no time in which it failed.
func TestAWaitDoesNotCountForGivingUp(t *testing.T) {
	start := time.Unix(1_800_000_000, 0).UTC()
	read := func(string) (*v.ClusterRecord, error) {
		return v.ClusterRecord_builder{StreamType: "order", StreamId: "1", Version: 1, Event: &v.DecidedEvent{}}.Build(), nil
	}
	var f Failure
	step := func(after time.Duration, p v.ParkedEvent_builder) *v.DeliveryFailure {
		t.Helper()
		p.Position = "p"
		var err error
		if f, err = (Settlement{Now: start.Add(after), Generation: 1}).failure(read, f, p.Build()); err != nil {
			t.Fatal(err)
		}
		return f.message(1)
	}
	at := func(after time.Duration) int64 { return start.Add(after).UnixMicro() }
	for _, s := range []struct {
		after          time.Duration
		event          v.ParkedEvent_builder
		failures       uint32
		since, counted int64
	}{
		{0, v.ParkedEvent_builder{}, 1, at(0), at(0)},
		{time.Minute, v.ParkedEvent_builder{Waiting: true, Needs: "order/7"}, 1, at(time.Minute), 0},
		{time.Hour, v.ParkedEvent_builder{Waiting: true}, 1, at(time.Minute), 0},
		{2*time.Hour + time.Minute, v.ParkedEvent_builder{}, 2, at(0), at(2 * time.Hour)},
		{2*time.Hour + 2*time.Minute, v.ParkedEvent_builder{}, 3, at(0), at(2 * time.Hour)},
		{3 * time.Hour, v.ParkedEvent_builder{Waiting: true}, 3, at(3 * time.Hour), 0},
		{4 * time.Hour, v.ParkedEvent_builder{}, 4, at(0), at(3 * time.Hour)},
		{5 * time.Hour, v.ParkedEvent_builder{UnreadStep: true}, 5, at(0), 0},
		{6 * time.Hour, v.ParkedEvent_builder{Waiting: true}, 5, at(6 * time.Hour), 0},
		{7 * time.Hour, v.ParkedEvent_builder{}, 6, at(0), at(7 * time.Hour)},
	} {
		if m := step(s.after, s.event); m.GetFailures() != s.failures || m.GetSinceMicros() != s.since || m.GetCountedMicros() != s.counted {
			t.Errorf("after %v: %v, want %+v", s.after, m, s)
		}
	}
}

// Nobody retries a stream about which an operator decides, also no worker that knows the
// event that it waits for. The lane must not promise one.
func TestAReservedStreamIsDueForNobody(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	f := Failure{Stream: store.StreamRef{Type: "order", ID: "1"}, Next: 1, Generation: 1, Position: "p", Needs: "order/7", Waits: 1, Since: now, Reservation: "r"}
	key := ParkedKey("mail", f.Stream)
	entry := v.StateEntry_builder{Key: key, Version: 1, Value: Put(key, f, Any).GetValue()}.Build()
	changes, err := DeliveryChanges(nil, map[string]*v.StateEntry{key: entry})
	if err != nil {
		t.Fatal(err)
	}
	knows := []string{"order/7"}
	lane := changes["mail"].Apply(Lane{}, now)
	index := Index(nil).Change(changes["mail"])
	lane.RetryAt = index.RetryAt(2, now)
	if _, retry := lane.Ready(false, now, knows); retry {
		t.Error("the lane is due")
	}
	if due, err := Retry(knows, 2, now, index.First); err != nil || len(due) != 0 {
		t.Errorf("due: %v %v", due, err)
	}
}
