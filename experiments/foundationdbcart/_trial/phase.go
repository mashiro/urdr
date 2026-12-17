package main

import (
	"math/bits"
	"sync/atomic"
	"time"
)

// histogram uses sixteen bins per octave above 16 microseconds.
type histogram struct {
	bins [1024]atomic.Uint64
	sum  atomic.Uint64
}

type stats struct {
	N, P95, P99 uint64
	Mean        float64
}

func (h *histogram) add(n uint64) {
	shift := max(0, bits.Len64(n)-5)
	h.bins[shift*16+int(n>>shift)].Add(1)
	h.sum.Add(n)
}

func (h *histogram) summary() stats {
	var s stats
	var counts [1024]uint64
	for i := range h.bins {
		counts[i] = h.bins[i].Load()
		s.N += counts[i]
	}
	if s.N == 0 {
		return s
	}
	s.Mean = float64(h.sum.Load()) / float64(s.N)
	quantile := func(q uint64) uint64 {
		var n uint64
		for i, c := range counts {
			n += c
			if n*100 >= q*s.N {
				shift := max(0, i/16-1)
				return uint64(i-shift*16+1)<<shift - 1
			}
		}
		panic("empty histogram")
	}
	s.P95 = quantile(95)
	s.P99 = quantile(99)
	return s
}

type phases struct{ read, callback, residual, total, stamp, retry histogram }

func (p *phases) summary() map[string]stats {
	return map[string]stats{
		"read":     p.read.summary(),
		"callback": p.callback.summary(),
		"residual": p.residual.summary(),
		"total":    p.total.summary(),
		"stamp":    p.stamp.summary(),
		"retry":    p.retry.summary(),
	}
}

type window struct{ commit, ack phases }

type measurement struct {
	target         *phases
	attempts       uint64
	start          time.Time
	callback, read time.Duration
}

func (m *measurement) begin() {
	m.start = time.Now()
}

func (m *measurement) end() {
	m.callback += time.Since(m.start)
	m.attempts++
}

// finish includes binding setup, scheduling and retry delays in residual.
func (m *measurement) finish(elapsed time.Duration) {
	p := m.target
	p.read.add(uint64(m.read.Microseconds()))
	p.callback.add(uint64(m.callback.Microseconds()))
	p.residual.add(uint64((elapsed - m.callback).Microseconds()))
	p.total.add(uint64(elapsed.Microseconds()))
	p.retry.add(max(1, m.attempts) - 1)
}

// wait measures blocking on an issued future, including panic on FDB errors.
func (m *measurement) wait(f interface{ MustGet() []byte }) []byte {
	if m.target == nil {
		return f.MustGet()
	}
	start := time.Now()
	defer func() { m.read += time.Since(start) }()
	return f.MustGet()
}
