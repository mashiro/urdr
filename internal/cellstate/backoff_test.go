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

// A worker that is behind gets what waits for a later release only when nobody has
// taken it for a while.
func TestAnEventThatNobodyTakesComesToEverybody(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	ref := store.StreamRef{Type: "order", ID: "1"}
	parks := Parks{streams: map[store.StreamRef]Failure{ref: {Stream: ref, Position: "p", Generation: 1, Waits: 1, Later: true, RetryAt: start}}}
	parked := Lane{Parked: 1, LaterAt: start}
	blocked := Lane{Failed: true, BlockedUntil: start, BlockedLater: true}
	for _, at := range []struct {
		after  time.Duration
		behind bool
		want   bool
	}{{0, false, true}, {0, true, false}, {laterGrace - 1, true, false}, {laterGrace, true, true}} {
		now := start.Add(at.after)
		if _, due := parks.Due(1, now, at.behind); due != at.want {
			t.Errorf("%+v: due %v", at, due)
		}
		if _, retry := parked.Ready(false, now, at.behind); retry != at.want {
			t.Errorf("%+v: retry %v", at, retry)
		}
		if fresh, _ := blocked.Ready(true, now, at.behind); fresh != at.want {
			t.Errorf("%+v: fresh %v", at, fresh)
		}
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
		{time.Minute, v.ParkedEvent_builder{Waiting: true, LaterRelease: true}, 1, at(time.Minute), 0},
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
