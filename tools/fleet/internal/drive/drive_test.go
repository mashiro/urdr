package drive

import (
	"testing"
	"time"
)

func TestIDs(t *testing.T) {
	seen := map[string]bool{}
	for _, i := range []int{0, 1, 2, 65535, 65536, Space - 1} {
		id := ID(i)
		if len(id) != 12 || seen[id] || Index(id) != i {
			t.Fatal(i, id, Index(id))
		}
		seen[id] = true
	}
	// Neighbours land far apart, so a cohort spreads over the key range.
	if a, b := ID(1), ID(2); a[:6] == b[:6] {
		t.Fatal(a, b)
	}
	for _, bad := range []string{"", "cart", "cart-0000001", "cart99999999", "tray00000001", "cart0000001"} {
		if Index(bad) != -1 {
			t.Fatal(bad)
		}
	}
}

func TestSchedule(t *testing.T) {
	if Arrival(0, 1000) != 0 || Arrival(1000, 1000) != time.Second || Arrival(1, 64000) != 15625*time.Nanosecond {
		t.Fatal("arrival")
	}
	for _, apps := range []int{1, 2, 4} {
		counts := make([]int, apps)
		for i := range 16000 {
			counts[Destination(i, apps)]++
		}
		for _, n := range counts {
			if n != 16000/apps {
				t.Fatal(counts)
			}
		}
	}
}

func TestSummarize(t *testing.T) {
	ms := time.Millisecond
	window := 100 * ms
	slots := []Slot{
		{Due: 0, Sent: 1 * ms, Done: 11 * ms, Position: "a"},         // in the window
		{Due: 10 * ms, Sent: 10 * ms, Done: 30 * ms, Position: "b"},  // in the window
		{Due: 20 * ms, Sent: 90 * ms, Done: 120 * ms, Position: "c"}, // sent late, finished after
		{Due: 30 * ms, Sent: 100 * ms, Skip: true},                   // never sent
		{Due: 40 * ms, Sent: 41 * ms, Done: 50 * ms, Err: "boom"},    // failed
	}
	w := Summarize(slots, 50, window)
	if w.Target != 50 || w.Offered != 5 || w.Sent != 4 || w.Unsent != 1 || w.OK != 3 || w.InWindow != 2 || w.Late != 1 || w.Failed != 1 {
		t.Fatal(w)
	}
	if w.PerSecond != 20 {
		t.Fatal(w.PerSecond)
	}
	// End to end from the scheduled time, and its two parts.
	if w.TotalP99 != (100*ms).Microseconds() || w.WaitP99 != (70*ms).Microseconds() || w.ServeP99 != (30*ms).Microseconds() {
		t.Fatal(w)
	}
	if w.TotalP50 != (20 * ms).Microseconds() {
		t.Fatal(w.TotalP50)
	}
	if got := Summarize(nil, 50, window); got.Offered != 0 || got.TotalP99 != 0 || got.PerSecond != 0 {
		t.Fatal(got)
	}
}
