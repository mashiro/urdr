//go:build densesystem

package main

import (
	"testing"
	"time"
)

func TestHybridCopyCost(t *testing.T) {
	at := time.Unix(1, 0)
	tick := func(i int) time.Time { return at.Add(time.Duration(i) * time.Millisecond) }
	// A grant spanning three measurement intervals must not charge all
	// its time to the last interval. Count rows only when ACK completes.
	samples := []copySample{
		{tick(0), tick(2), tick(2), tick(2), 0},
		{tick(2), tick(5), tick(10), tick(17), 42},
		{tick(18), tick(19), tick(20), tick(21), 1},
	}
	for _, tc := range []struct {
		from, to int
		want     copyCost
	}{
		{0, 4, copyCost{4000, 0, 0, 0, 0}},
		{4, 12, copyCost{1000, 5000, 2000, 0, 0}},
		{12, 17, copyCost{0, 0, 5000, 1, 42}},
		{17, 22, copyCost{1000, 1000, 1000, 1, 1}},
	} {
		if got := measureCopy(samples, tick(tc.from), tick(tc.to)); got != tc.want {
			t.Fatalf("%d..%d got %+v want %+v", tc.from, tc.to, got, tc.want)
		}
	}
}

type copySample struct {
	start, pulled, saved, acked time.Time
	rows                        int
}

type copyCost struct {
	pull, save, ack int64
	grants, rows    int
}

func measureCopy(samples []copySample, from, to time.Time) copyCost {
	overlap := func(a, b time.Time) time.Duration {
		if a.Before(from) {
			a = from
		}
		if b.After(to) {
			b = to
		}
		return max(0, b.Sub(a))
	}
	var pull, save, ack time.Duration
	var c copyCost
	for _, s := range samples {
		pull += overlap(s.start, s.pulled)
		save += overlap(s.pulled, s.saved)
		ack += overlap(s.saved, s.acked)
		if s.rows > 0 && s.acked.After(from) && !s.acked.After(to) {
			c.grants++
			c.rows += s.rows
		}
	}
	c.pull, c.save, c.ack = pull.Microseconds(), save.Microseconds(), ack.Microseconds()
	return c
}

func TestHybridConcurrency(t *testing.T) {
	for i := range 4 {
		if got := hybridWorkers(i, i, "wide"); got != 256 {
			t.Fatal(got)
		}
		if got := hybridWorkers(i, i, "hold"); got != 128 {
			t.Fatal(got)
		}
	}
	for _, tc := range []struct {
		run  int
		want [4]int
	}{
		{0, [4]int{16, 32, 64, 128}}, {1, [4]int{16, 32, 64, 128}},
		{2, [4]int{128, 64, 32, 16}}, {3, [4]int{128, 64, 32, 16}},
	} {
		for k, want := range tc.want {
			if got := hybridWorkers(tc.run, k, "1"); got != want || 256%got != 0 {
				t.Fatal(tc.run, k, got, want)
			}
			if got := hybridWorkers(tc.run, k, "0"); got != 16 {
				t.Fatal(got)
			}
		}
	}
}

// hybridWorkers keeps a single writer per cart and reverses the sweep
// within each layout so that each width sees both short and long histories.
func hybridWorkers(run, block int, sweep string) int {
	if sweep == "wide" {
		return 256
	}
	if sweep == "hold" {
		return 128
	}
	if sweep != "1" {
		return 16
	}
	if run >= 2 {
		block = 3 - block
	}
	return 16 << block
}
