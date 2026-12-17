//go:build densesystem

package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestHybridOutage(t *testing.T) {
	left := map[int64]int{10: 17, 11: 0, 12: 0, 13: 9}
	right := map[int64]int{11: 9500, 12: 10100}
	check := func(want int) {
		t.Helper()
		if got := survivingWrites(10_100_000, 13_100_000, left, right); got != want {
			t.Fatal(got, want)
		}
	}
	check(19600)
	left[11] = 1
	check(0)
	delete(left, 11)
	check(0)
	left[11] = 0
	right[12] = 0
	check(0)
}

// survivingWrites requires an explicit zero for the frozen shop and
// forward progress in every full second on the other shop.
func survivingWrites(start, end int64, left, right map[int64]int) int {
	if end-start < 3_000_000 {
		return 0
	}
	total := 0
	for second := (start + 999999) / 1000000; second < end/1000000; second++ {
		if n, ok := left[second]; !ok || n != 0 || right[second] <= 0 {
			return 0
		}
		total += right[second]
	}
	return total
}

func TestHybridOutageLogs(t *testing.T) {
	dir := os.Getenv("HYBRID_LOGS")
	if dir == "" {
		t.Skip()
	}
	var start, end int64
	read := func(name string) map[int64]int {
		t.Helper()
		f, err := os.Open(dir + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		wall := make(map[int64]int)
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "OUTAGE "):
				if name != "left" || start != 0 {
					t.Fatal(line)
				}
				if _, err := fmt.Sscanf(line, "OUTAGE %d %d", &start, &end); err != nil {
					t.Fatal(err)
				}
			case strings.HasPrefix(line, "WALL "):
				var second int64
				var n int
				if _, err := fmt.Sscanf(line, "WALL TestHybridBoundary/0 %d %d", &second, &n); err != nil {
					t.Fatal(err)
				}
				if _, ok := wall[second]; ok {
					t.Fatal("duplicate second", second)
				}
				wall[second] = n
			}
		}
		if err := sc.Err(); err != nil {
			t.Fatal(err)
		}
		return wall
	}
	left, right := read("left"), read("right")
	n := survivingWrites(start, end, left, right)
	if n == 0 {
		t.Fatal("no proof of independent progress", start, end)
	}
	t.Log("surviving writes", n)
}

func TestHybridRecoveryCounts(t *testing.T) {
	for _, tc := range []struct {
		timed, replay, fallback int64
		outage, want            bool
	}{
		{8, 0, 0, false, true}, {5, 2, 1, true, true}, {5, 2, 1, false, false},
		{5, 2, 0, true, false}, {7, 1, 1, true, false},
	} {
		if completeTimings(8, tc.timed, tc.replay, tc.fallback, tc.outage) != tc.want {
			t.Fatal(tc)
		}
	}
}

// completeTimings permits explicitly identified untimed successful
// responses only in the shop subjected to the outage.
func completeTimings(n, timed, replay, fallback int64, outage bool) bool {
	return timed+replay+fallback == n && (outage || timed == n)
}

func TestHybridRetryCounts(t *testing.T) {
	for _, tc := range []struct {
		calls            [3]int64
		failed, replayed int64
		outage, want     bool
	}{
		{[3]int64{0, 0, 8}, 0, 0, false, true},
		{[3]int64{2, 34, 10}, 2, 2, true, true},
		{[3]int64{2, 34, 10}, 2, 2, false, false},
		{[3]int64{2, 34, 9}, 2, 2, true, false},
		{[3]int64{2, 34, 11}, 2, 2, true, false},
		{[3]int64{0, 0, 10}, 2, 2, true, false},
		{[3]int64{0, 1, 8}, 0, 0, true, false},
	} {
		if completeCalls(tc.calls, 8, tc.failed, tc.replayed, tc.outage) != tc.want {
			t.Fatal(tc)
		}
	}
}

// completeCalls retains the exact successful decision count. A replay
// can read pinned history and leave the next proposal with a stale head.
// Each failed commit attempt then needs a fresh outcome lookup.
func completeCalls(calls [3]int64, total, failed, replayed int64, outage bool) bool {
	if !outage {
		return failed == 0 && replayed == 0 && calls == [3]int64{0, 0, total}
	}
	return calls[2] == total+failed && calls[0] == failed && (calls[1] == 0 || replayed > 0 || failed > 0)
}
