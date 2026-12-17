//go:build densesystem

package main

import (
	"testing"
	"time"
)

func TestSystemWindow(t *testing.T) {
	s := time.Second
	slots := []sysSlot{
		{sent: s, done: 2 * s, token: "pre"},
		{sent: 3 * s, done: 6 * s, token: "inflight"},
		{sent: 5 * s, done: 7 * s, token: "post"},
		{sent: 6 * s, done: 10 * s, token: "late"},
		{skip: "busy"}, {skip: "late"}, {sent: 6 * s, done: 7 * s, err: "timeout"},
	}
	for i := range slots {
		slots[i].due = slots[i].sent
	}
	got := sysStats(slots, 10*s, 4*s, 8*s)
	if got.OK != 4 || got.InWindow != 3 || got.Busy != 1 || got.Late != 1 || got.Errors != 1 || got.Before != 1 || got.Down != 1 || got.RecoveryMS != 3000 || got.P95US != 4000000 || got.P99US != 4000000 || got.Rate != 3.0/9 {
		t.Fatal(got)
	}
	if sysStats([]sysSlot{{due: 8 * s, sent: 8 * s, done: 9 * s, token: "second"}}, 16*s, 0, 0).Rate != 0.125 {
		t.Fatal("wrong second window denominator")
	}
	if sysStats(slots[:2], 10*s, 4*s, 8*s).RecoveryMS != -1 {
		t.Fatal("in-flight response counted as recovery")
	}
}

func TestSystemPlan(t *testing.T) {
	for _, name := range []string{"base", "apps", "gateways", "kill-gateway", "kill-fdb"} {
		p, ok := sysPlan(name)
		if !ok || p.apps*p.gateways > 2 || p.apps < 1 || p.gateways < 1 || len(p.due) != map[bool]int{true: 96, false: 48}[p.kill != ""] {
			t.Fatal(name, p)
		}
		for i, d := range p.due {
			if d >= p.end || i > 0 && d <= p.due[i-1] {
				t.Fatal(name, i, d)
			}
		}
	}
	if _, ok := sysPlan("unknown"); ok {
		t.Fatal("unbounded plan")
	}
}
