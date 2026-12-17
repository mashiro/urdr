//go:build densesystem

package main

import (
	"slices"
	"time"
)

type sysLayout struct {
	apps, gateways int
	kill           string
	due            []time.Duration
	end            time.Duration
}

func sysPlan(name string) (sysLayout, bool) {
	p := sysLayout{apps: 1, gateways: 1}
	switch name {
	case "base":
	case "apps":
		p.apps = 2
	case "gateways":
		p.gateways = 2
	case "kill-gateway":
		p.gateways = 2
		p.kill = "gateway"
	case "kill-fdb":
		p.kill = "fdb"
	default:
		return p, false
	}
	add := func(seconds, rate int) {
		for i := range seconds * rate {
			p.due = append(p.due, p.end+time.Duration(i)*time.Second/time.Duration(rate))
		}
		p.end += time.Duration(seconds) * time.Second
	}
	if p.kill != "" {
		add(24, 4)
	} else {
		add(8, 2)
		add(8, 4)
	}
	return p, true
}

type sysSlot struct {
	due, sent, done      time.Duration
	id, token, skip, err string
}

type sysSummary struct {
	OK, InWindow, Busy, Late, Errors, Before, Down int
	RecoveryMS, P95US, P99US                       int64
	Rate                                           float64
}

func sysStats(slots []sysSlot, end, loss, restore time.Duration) sysSummary {
	r := sysSummary{RecoveryMS: -1}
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
			if loss > 0 && v.done < loss {
				r.Before++
			}
			if loss > 0 && v.sent >= loss {
				if v.done < restore {
					r.Down++
				}
				d := (v.done - loss).Milliseconds()
				if r.RecoveryMS < 0 || d < r.RecoveryMS {
					r.RecoveryMS = d
				}
			}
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
