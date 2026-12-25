package cellstate

import (
	"math"
	"testing"
	"time"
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
