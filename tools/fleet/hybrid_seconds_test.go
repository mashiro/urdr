package main

import (
	"bufio"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestHybridCommon(t *testing.T) {
	left := shopWindow{[]int64{10_100_000, 11_100_000, 13_100_000}, map[int64]int{10: 1, 11: 10500, 12: 10000, 13: 3}}
	right := shopWindow{[]int64{10_900_000, 12_000_000, 14_000_000}, map[int64]int{10: 5, 11: 10500, 12: 9900, 13: 9000}}
	got, err := commonSeconds(left, right)
	if err != nil || !reflect.DeepEqual(got, []int{21000, 19900}) {
		t.Fatal(got, err)
	}
	delete(right.wall, 12)
	if _, err := commonSeconds(left, right); err == nil {
		t.Fatal("accepted missing second")
	}
	right.wall[12] = 0
	if got, err := commonSeconds(left, right); err != nil || got[1] != 10000 {
		t.Fatal("explicit zero", got, err)
	}
	right.ends = []int64{12_900_000, 14_000_000}
	if _, err := commonSeconds(left, right); err == nil {
		t.Fatal("no common second")
	}
}

type shopWindow struct {
	ends []int64
	wall map[int64]int
}

func commonSeconds(a, b shopWindow) ([]int, error) {
	start := (max(a.ends[0], b.ends[0]) + 999999) / 1000000
	stop := min(a.ends[len(a.ends)-1], b.ends[len(b.ends)-1]) / 1000000
	if start >= stop {
		return nil, fmt.Errorf("no shared whole second")
	}
	var totals []int
	for sec := start; sec < stop; sec++ {
		left, l := a.wall[sec]
		right, r := b.wall[sec]
		if !l || !r {
			return nil, fmt.Errorf("missing sample at %d", sec)
		}
		totals = append(totals, left+right)
	}
	return totals, nil
}

// TestHybridSummary recomputes throughput from a pair of extracted
// shop logs. Full SQL and log verification runs inside each trial.
func TestHybridSummary(t *testing.T) {
	prefix := os.Getenv("HYBRID_RESULTS")
	if prefix == "" {
		prefix = "testdata/pair"
	}
	read := func(i int) shopWindow {
		t.Helper()
		f, err := os.Open(fmt.Sprintf("%s-%d.txt", prefix, i))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		w := shopWindow{wall: make(map[int64]int)}
		scan := bufio.NewScanner(f)
		total := 0
		var source string
		for scan.Scan() {
			line := scan.Text()
			switch {
			case strings.HasPrefix(line, "SOURCE "):
				if _, err := fmt.Sscanf(line, "SOURCE TestHybridBoundary/0 %s", &source); err != nil {
					t.Fatal(err)
				}
			case strings.HasPrefix(line, "BOUNDARY "):
				var block int
				var us int64
				if _, err := fmt.Sscanf(line, "BOUNDARY TestHybridBoundary/0 %d %d", &block, &us); err != nil || block != len(w.ends) || us <= 0 || block > 0 && w.ends[block-1] >= us {
					t.Fatal(line, err)
				}
				w.ends = append(w.ends, us)
			case strings.HasPrefix(line, "WALL "):
				var sec int64
				var count int
				if _, err := fmt.Sscanf(line, "WALL TestHybridBoundary/0 %d %d", &sec, &count); err != nil || count < 0 {
					t.Fatal(line, err)
				}
				if _, ok := w.wall[sec]; ok {
					t.Fatal("duplicate", line)
				}
				w.wall[sec] = count
				total += count
			}
		}
		if err := scan.Err(); err != nil {
			t.Fatal(err)
		}
		if source != fmt.Sprintf("source-TestHybridBoundary/0-shop-%d", i) || len(w.ends) < 9 || total != 16384*(len(w.ends)-1) {
			t.Fatal(source, total, len(w.ends))
		}
		return w
	}
	a, b := read(0), read(1)
	n := len(a.ends) - 1
	if n != len(b.ends)-1 {
		t.Fatal("unequal offers")
	}
	samples, err := commonSeconds(a, b)
	if err != nil {
		t.Fatal(err)
	}
	below := 0
	for _, v := range samples {
		if v < 20000 {
			below++
		}
	}
	rate := func(k int) float64 {
		us := max(a.ends[n], b.ends[n]) - min(a.ends[n-k], b.ends[n-k])
		return float64(k) * 32768e6 / float64(us)
	}
	t.Logf("overall %.2f/s, last eight %.2f/s, minimum %d/s, %d/%d shared seconds below 20000", rate(n), rate(8), slices.Min(samples), below, len(samples))
}
