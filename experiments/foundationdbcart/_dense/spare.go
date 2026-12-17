package main

import (
	"context"
	"math"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

type spareSample struct {
	ticket                             string
	Name, Position                     string
	Issued, Selected, GetNS, InspectNS int64
	Checked, Unknown, Pending          int
	Other                              []int
}

// inspect examines only the unchecked suffix in cyclic order. It cannot
// issue reads, block on pending futures or return a transaction error.
func (g *gateway) inspect(ctx context.Context, name string, at time.Time, start, offset int, tails, lanes []fdb.FutureByteSlice) *spareSample {
	began := time.Now()
	s := &spareSample{Name: name, Selected: at.UnixNano()}
	for i := offset + 1; i < len(tails); i++ {
		if g.capSpare && (s.Checked == 8 || len(s.Other) == 2) {
			break
		}
		if ctx.Err() != nil {
			return nil
		}
		j := (start + i) % len(tails)
		s.Checked++
		if !tails[j].IsReady() || !lanes[j].IsReady() {
			s.Unknown++
			s.Pending++
			continue
		}
		before := time.Now()
		counter, e1 := tails[j].Get()
		raw, e2 := lanes[j].Get()
		s.GetNS += time.Since(before).Nanoseconds()
		tail, e3 := number(counter)
		l, e4 := readLane(raw)
		a := l.Active
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil || !l.validAt(tail) || l.Generation == math.MaxUint64 ||
			(a != nil && (a.Source != g.source || a.Subscriber != name || a.Shard != j || a.Expires.IsZero())) {
			s.Unknown++
			continue
		}
		if l.available(tail, at) {
			s.Other = append(s.Other, j)
		}
	}
	s.InspectNS = time.Since(began).Nanoseconds()
	return s
}
