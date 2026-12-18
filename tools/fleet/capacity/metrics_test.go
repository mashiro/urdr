//go:build fdb

package main

import (
	"slices"
	"time"
)

const dispatchLimit = 50 * time.Millisecond

func arrival(i, rate int) time.Duration { return time.Duration(i) * time.Second / time.Duration(rate) }

type window struct {
	OK, InWindow, Busy, Late, Errors int
	Rate                             float64
	P95US, P99US                     int64
	Offered, Pending, SlowDispatch   int
	DispatchP99US                    int64
	Limited                          bool
}

func cohort(slots []sysSlot, end time.Duration) window {
	stats := sysStats(slots, end)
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
type sysSlot struct {
	due, sent, done      time.Duration
	id, token, skip, err string
}

type sysSummary struct {
	OK, InWindow, Busy, Late, Errors int
	P95US, P99US                     int64
	Rate                             float64
}

func sysStats(slots []sysSlot, end time.Duration) sysSummary {
	var r sysSummary
	if len(slots) == 0 {
		return r
	}
	var lat []time.Duration
	for _, v := range slots {
		switch {
		case v.skip == "busy":
			r.Busy++
		case v.skip == "late":
			r.Late++
		case v.err != "" || v.token == "":
			r.Errors++
		default:
			r.OK++
			if v.done < end {
				r.InWindow++
			}
			lat = append(lat, v.done-v.due)
		}
	}
	if len(lat) > 0 {
		slices.Sort(lat)
		r.P95US = lat[(95*len(lat)-1)/100].Microseconds()
		r.P99US = lat[(99*len(lat)-1)/100].Microseconds()
	}
	r.Rate = float64(r.InWindow) / (end - slots[0].due).Seconds()
	return r
}
