//go:build densesystem

package main

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"time"
)

const (
	warmEnd       = 60 * time.Second
	testEnd       = warmEnd + 300*time.Second
	dispatchLimit = 50 * time.Millisecond
)

func arrival(i, rate int) time.Duration { return time.Duration(i) * time.Second / time.Duration(rate) }

func expired(due, now time.Duration) bool {
	return now-due > dispatchLimit || now >= testEnd || due < warmEnd && now >= warmEnd
}

type window struct {
	OK, InWindow, Busy, Late, Errors int
	Rate                             float64
	P95US, P99US                     int64
	Offered, Pending, SlowDispatch   int
	DispatchP99US                    int64
	Limited                          bool
}

func cohort(slots []sysSlot, end time.Duration) window {
	stats := sysStats(slots, end, 0, 0)
	w := window{
		Offered: len(slots), OK: stats.OK, InWindow: stats.InWindow,
		Busy: stats.Busy, Late: stats.Late, Errors: stats.Errors,
		Rate: stats.Rate, P95US: stats.P95US, P99US: stats.P99US,
	}
	var starts []time.Duration
	for _, s := range slots {
		if s.skip != "" {
			continue
		}
		if s.done >= end {
			w.Pending++
		}
		starts = append(starts, s.sent-s.due)
		if s.sent-s.due > dispatchLimit {
			w.SlowDispatch++
		}
	}
	if len(starts) > 0 {
		slices.Sort(starts)
		w.DispatchP99US = starts[(99*len(starts)-1)/100].Microseconds()
	}
	w.Limited = w.Late+w.Busy+w.SlowDispatch > 0
	return w
}

type ackSample struct {
	At               time.Duration
	Committed, Acked uint64
}
type backlog struct {
	Mean              [5]float64
	Count             [5]int
	Peak              uint64
	Complete, Growing bool
}

func trend(samples []ackSample) backlog {
	b := backlog{Complete: true}
	prev := ackSample{At: warmEnd}
	for _, s := range samples {
		if s.At < warmEnd || s.At >= testEnd {
			continue
		}
		if s.At-prev.At > 3*time.Second || s.Acked > s.Committed || s.Committed < prev.Committed || s.Acked < prev.Acked {
			b.Complete = false
		}
		prev = s
		i := (s.At - warmEnd) / time.Minute
		b.Count[i]++
		b.Mean[i] += float64(s.Committed - s.Acked)
		b.Peak = max(b.Peak, s.Committed-s.Acked)
	}
	for i, n := range b.Count {
		if n < 55 {
			b.Complete = false
		}
		if n > 0 {
			b.Mean[i] /= float64(n)
		}
	}
	b.Complete = b.Complete && testEnd-prev.At <= 3*time.Second
	b.Growing = b.Mean[2] < b.Mean[3] && b.Mean[3] < b.Mean[4]
	return b
}

type lossRecord struct {
	Trial, Target                            string
	LossUnixMS, RestoreUnixMS, UncertaintyMS int64
}
type outage struct {
	Before, Down, Failures, Unsent int
	RecoveryMS                     int64
	ACKAdvanced                    bool
}

func recovery(f lossRecord, trial, target string, startMS int64, slots []sysSlot, samples []ackSample) (outage, error) {
	r := outage{RecoveryMS: -1}
	stop := startMS + testEnd.Milliseconds()
	if f.Trial != trial || f.Target != target || target == "" || f.UncertaintyMS < 1 || f.UncertaintyMS >= 150000 ||
		f.LossUnixMS <= startMS+warmEnd.Milliseconds()+f.UncertaintyMS || f.LossUnixMS >= stop-f.UncertaintyMS ||
		(f.RestoreUnixMS != 0 && f.RestoreUnixMS <= f.LossUnixMS+2*f.UncertaintyMS) {
		return r, fmt.Errorf("invalid supervisor record %+v", f)
	}
	if f.RestoreUnixMS != 0 {
		stop = min(stop, f.RestoreUnixMS)
	}
	loss := time.Duration(f.LossUnixMS-startMS) * time.Millisecond
	u := time.Duration(f.UncertaintyMS) * time.Millisecond
	end := time.Duration(stop-startMS)*time.Millisecond - u
	for _, s := range slots {
		if s.skip != "" {
			if s.due > loss+u && s.due < end {
				r.Unsent++
			}
			continue
		}
		if s.err != "" || s.token == "" {
			if s.sent > loss+u && s.sent < end {
				r.Failures++
			}
			continue
		}
		if s.done < loss-u {
			r.Before++
		}
		if s.sent <= loss+u {
			continue
		}
		if s.done < end {
			r.Down++
		}
		ms := (s.done - loss).Milliseconds()
		if r.RecoveryMS < 0 || ms < r.RecoveryMS {
			r.RecoveryMS = ms
		}
	}
	var first uint64
	seen := false
	for _, s := range samples {
		if s.At <= loss+u || s.At >= end {
			continue
		}
		if !seen {
			first = s.Acked
			seen = true
		} else if s.Acked > first {
			r.ACKAdvanced = true
		}
	}
	return r, nil
}

const (
	headPart byte = 1 << iota
	historyPart
	logPart
	outcomePart
	sqlPart
	allParts = headPart | historyPart | logPart | outcomePart | sqlPart
)

type proof struct {
	mask  byte
	token string
	hash  [sha256.Size]byte
}

func (p *proof) add(part byte, token string, s sysSlot) bool {
	if s.skip != "" || p.mask&part != 0 {
		return false
	}
	if part != headPart {
		if token == "" || s.token != "" && token != s.token || p.token != "" && token != p.token {
			return false
		}
		p.token = token
	}
	p.mask |= part
	return true
}

type auditResult struct {
	Confirmed, Lost, Unconfirmed, MissingAfterError, Invalid int
	LostExamples                                             []string
}

func (a auditResult) fullyConfirmed(expected int) bool {
	return a.Confirmed == expected && a.Lost+a.Invalid+a.MissingAfterError+a.Unconfirmed == 0
}

func auditCounts(slots []sysSlot, rows []proof) auditResult {
	var a auditResult
	for i, s := range slots {
		m := rows[i].mask
		switch {
		case s.skip != "":
			if m != 0 {
				a.Invalid++
			}
		case s.token != "":
			a.Confirmed++
			if m != allParts {
				a.Lost++
				if len(a.LostExamples) < 8 {
					a.LostExamples = append(a.LostExamples, s.id)
				}
			}
		case m == allParts:
			a.Unconfirmed++
		case m == 0:
			a.MissingAfterError++
		default:
			a.Invalid++
		}
	}
	return a
}

func qualified(warm, measured window, b backlog, drain time.Duration, a auditResult) bool {
	return !warm.Limited && !measured.Limited && warm.Errors+measured.Errors == 0 &&
		measured.P99US < 1000000 && b.Complete && !b.Growing && drain >= 0 && drain <= 30*time.Second &&
		a.fullyConfirmed(warm.Offered+measured.Offered)
}
