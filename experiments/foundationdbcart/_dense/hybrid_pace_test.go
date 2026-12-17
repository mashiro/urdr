//go:build densesystem

package main

import (
	"testing"
	"time"
)

func TestHybridSchedule(t *testing.T) {
	base := time.Unix(101, 0)
	p := arrivalPlan{base: base, rate: 21000}
	if p.due(0) != base || p.due(21000) != base.Add(time.Second) || p.due(32768) != base.Add(1560380952*time.Nanosecond) {
		t.Fatal("rounded or restarted a block")
	}
	// Prior dispatch took a full second beyond its slot. Its successor
	// is still due according to the original clock.
	var samples [4]time.Duration
	for i := range samples {
		samples[i] = base.Add(time.Second).Sub(p.due(i))
	}
	if samples[3] != 999857143*time.Nanosecond {
		t.Fatal(samples)
	}
	var buckets [4]int
	for _, at := range []time.Duration{0, time.Second - time.Nanosecond, time.Second, 3*time.Second + time.Millisecond} {
		buckets[p.second(base.Add(at))]++
	}
	if buckets != [4]int{2, 1, 0, 1} {
		t.Fatal(buckets)
	}
}

// arrivalPlan keeps one offered schedule across block boundaries. The
// driver still serializes each cart. A late writer carries its queue.
type arrivalPlan struct {
	base time.Time
	rate int
}

func (p arrivalPlan) due(i int) time.Time {
	return p.base.Add(time.Duration(i) * time.Second / time.Duration(p.rate))
}

func (p arrivalPlan) second(at time.Time) int {
	return int(at.Sub(p.base) / time.Second)
}

func TestHybridSharedSeconds(t *testing.T) {
	base := time.Unix(100, 950000000)
	p := arrivalPlan{base: base, rate: 10500}
	if p.wallSecond(base) != 100 || p.wallSecond(base.Add(50*time.Millisecond)) != 101 {
		t.Fatal("missed shared boundary")
	}
	other := arrivalPlan{base: base.Add(95 * time.Millisecond), rate: 10500}
	at := base.Add(1100 * time.Millisecond)
	if p.wallSecond(at) != 102 || other.wallSecond(at) != 102 {
		t.Fatal("clocks not aligned")
	}
}

// wallSecond projects monotonic elapsed time onto the VM clock at
// the start of each trial. Compare only full seconds common to both.
func (p arrivalPlan) wallSecond(at time.Time) int64 {
	return p.base.Add(at.Sub(p.base)).Unix()
}
