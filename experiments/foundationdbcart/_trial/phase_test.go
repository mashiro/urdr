package main

import (
	"testing"
	"time"
)

func TestPhases(t *testing.T) {
	var p phases
	x := measurement{target: &p, attempts: 2, callback: 6 * time.Millisecond, read: 4 * time.Millisecond}
	x.finish(10 * time.Millisecond)
	m := p.summary()
	if m["read"].Mean != 4000 || m["callback"].Mean != 6000 || m["residual"].Mean != 4000 || m["retry"].Mean != 1 || m["stamp"].N != 0 {
		t.Fatal(m)
	}
}

func TestHistogram(t *testing.T) {
	var h histogram
	if h.summary() != (stats{}) {
		t.Fatal("nonempty histogram")
	}
	for i := range 100 {
		h.add(uint64(i))
	}
	got := h.summary()
	if got != (stats{N: 100, Mean: 49.5, P95: 95, P99: 99}) {
		t.Fatal(got)
	}
}

// BenchmarkPhases includes clock calls and histogram updates for a fresh
// decision without the cost of the FDB calls themselves.
func BenchmarkPhases(b *testing.B) {
	var p phases
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m := measurement{target: &p}
			start := time.Now()
			m.begin()
			m.wait(ready{})
			m.wait(ready{})
			m.end()
			m.finish(time.Since(start))
			stamp := time.Now()
			p.stamp.add(uint64(time.Since(stamp).Microseconds()))
		}
	})
}

type ready struct{}

func (ready) MustGet() []byte { return nil }
