//go:build futureprobe

package main

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

func TestFutureSplit(t *testing.T) {
	p := new(futureLog)
	p.add(time.Unix(100, 0), 1000, 3000, 9000, 11000, nil)
	p.add(time.Unix(101, 0), 1000, 4000, 5000, 9000, fdb.Error{Code: 1020})
	s := p.total.summary()
	if s["submit"].Mean != 2.5 || s["pending"].Mean != 3.5 || s["resume"].Mean != 3 || s["whole"].Mean != 9 || p.errors.Load() != 1 {
		t.Fatal(s)
	}
}

type splits struct{ submit, pending, resume, whole histogram }

func (s *splits) summary() map[string]stats {
	return map[string]stats{"submit": s.submit.summary(), "pending": s.pending.summary(), "resume": s.resume.summary(), "whole": s.whole.summary()}
}

type futureLog struct {
	total   splits
	seconds [60]struct {
		unix              atomic.Int64
		n, whole, pending atomic.Uint64
	}
	errors atomic.Int64
}

func (p *futureLog) add(now time.Time, start, submitted, signal, done int64, err error) {
	if signal < submitted || signal > done || submitted < start {
		panic("invalid commit boundary")
	}
	if err != nil {
		p.errors.Add(1)
	}
	p.total.submit.add(uint64(submitted-start) / 1000)
	p.total.pending.add(uint64(signal-submitted) / 1000)
	p.total.resume.add(uint64(done-signal) / 1000)
	p.total.whole.add(uint64(done-start) / 1000)
	b := &p.seconds[now.Unix()%60]
	b.unix.Store(now.Unix())
	b.n.Add(1)
	b.whole.Add(uint64(done - start))
	b.pending.Add(uint64(signal - submitted))
}

func init() {
	fdb.ObserveCommit = new(futureLog).add
	startProbe = func() func(*testing.T) {
		p := new(futureLog)
		fdb.ObserveCommit = p.add
		return func(t *testing.T) {
			fdb.ObserveCommit = nil
			data, _ := json.Marshal(p.total.summary())
			t.Logf("future %d %s", p.errors.Load(), data)
			for i := range p.seconds {
				b := &p.seconds[i]
				if n := b.n.Load(); n > 0 {
					t.Logf("second %d %d %d %d", b.unix.Load(), n, b.whole.Load(), b.pending.Load())
				}
			}
		}
	}
}
