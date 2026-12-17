//go:build densesystem

package main

import (
	"testing"
	"time"
)

func synthetic() ([]sysSlot, []ackSample) {
	slots := make([]sysSlot, 360)
	samples := make([]ackSample, 360)
	for i := range slots {
		d := arrival(i, 1)
		slots[i] = sysSlot{due: d, sent: d, done: d + 10*time.Millisecond, token: "ok"}
		samples[i] = ackSample{d + 500*time.Millisecond, uint64(i + 1), uint64(i + 1)}
	}
	return slots, samples
}

func TestSustainTiming(t *testing.T) {
	slots, samples := synthetic()
	slots[59].done = 61 * time.Second
	warm := cohort(slots[:60], warmEnd)
	m := cohort(slots[60:], testEnd)
	if warm.Pending != 1 || warm.InWindow != 59 || m.Rate != 1 || m.Offered != 300 || m.P99US != 10000 || m.Limited {
		t.Fatal(warm, m)
	}
	slots[61].skip = "busy"
	slots[62].skip = "late"
	slots[63].err = "503"
	slots[64].sent += 60 * time.Millisecond
	slots[64].done += 60 * time.Millisecond
	for i := 350; i < 360; i++ {
		slots[i].done += 2 * time.Second
	}
	m = cohort(slots[60:], testEnd)
	if m.Busy != 1 || m.Late != 1 || m.Errors != 1 || m.Pending != 2 || m.OK != 297 || m.InWindow != 295 || !m.Limited || m.P99US != 2010000 {
		t.Fatal(m)
	}
	if !trend(samples).Complete || trend(samples).Growing || trend(samples[:340]).Complete {
		t.Fatal("coverage")
	}
	for i := 180; i < 360; i++ {
		samples[i].Acked -= uint64(i - 180)
	}
	if !trend(samples).Growing {
		t.Fatal("backlog")
	}
	if !expired(warmEnd-time.Millisecond, warmEnd) || !expired(testEnd-time.Millisecond, testEnd) || expired(warmEnd, warmEnd+dispatchLimit) || !expired(0, dispatchLimit+1) {
		t.Fatal("cutoff")
	}
	if arrival(8192*360, 8192) != testEnd {
		t.Fatal("drift")
	}
}

func TestSupervisor(t *testing.T) {
	slots, samples := synthetic()
	f := lossRecord{Trial: "x", Target: "db2", LossUnixMS: 121000, RestoreUnixMS: 150000, UncertaintyMS: 5}
	r, e := recovery(f, "x", "db2", 1000, slots[60:], samples)
	if e != nil || r.RecoveryMS != 1010 || r.Down != 28 || !r.ACKAdvanced || r.Before != 60 {
		t.Fatal(r, e)
	}
	f.RestoreUnixMS = 121500
	r, e = recovery(f, "x", "db2", 1000, slots[60:], samples)
	if e != nil || r.Down != 0 || r.ACKAdvanced || r.RecoveryMS != 1010 {
		t.Fatal(r, e)
	}
	f.Trial = "stale"
	if _, e = recovery(f, "x", "db2", 1000, slots, samples); e == nil {
		t.Fatal("wrong trial")
	}
}

func TestMockAudit(t *testing.T) {
	slots := []sysSlot{{token: "a"}, {err: "timeout"}, {err: "503"}, {skip: "busy"}}
	rows := make([]proof, len(slots))
	for i, key := range []string{"a", "b"} {
		for _, part := range []byte{headPart, historyPart, logPart, outcomePart, sqlPart} {
			if !rows[i].add(part, key, slots[i]) {
				t.Fatal(part)
			}
		}
	}
	a := auditCounts(slots, rows)
	if a.Lost != 0 || a.Unconfirmed != 1 || a.MissingAfterError != 1 || a.Invalid != 0 {
		t.Fatal(a)
	}
	if rows[0].add(sqlPart, "a", slots[0]) || rows[3].add(headPart, "", slots[3]) {
		t.Fatal("extra effects")
	}
	rows[0] = proof{}
	if rows[0].add(logPart, "b", slots[0]) {
		t.Fatal("changed token")
	}
	if auditCounts(slots, rows).Lost != 1 {
		t.Fatal("lost confirmation")
	}
}

func TestSustainGate(t *testing.T) {
	slots, samples := synthetic()
	w, m, b := cohort(slots[:60], warmEnd), cohort(slots[60:], testEnd), trend(samples)
	a := auditResult{Confirmed: 360}
	if !qualified(w, m, b, time.Second, a) {
		t.Fatal("healthy gate rejected")
	}
	for _, bad := range []string{"source", "warm error", "tail", "audit", "drain", "trend", "missing", "timed out"} {
		w, m, b, a := w, m, b, a
		d := time.Second
		switch bad {
		case "source":
			m.Limited = true
		case "warm error":
			w.Errors++
		case "tail":
			m.P99US = 1000000
		case "audit":
			a.Lost++
		case "drain":
			d = 31 * time.Second
		case "trend":
			b.Growing = true
		case "missing":
			b.Complete = false
		case "timed out":
			d = -1
		}
		if qualified(w, m, b, d, a) {
			t.Error(bad)
		}
	}
}

func TestNoPostLossSuccess(t *testing.T) {
	slots, samples := synthetic()
	f := lossRecord{Trial: "a", Target: "gateway1", LossUnixMS: 121000, UncertaintyMS: 5}
	slots[119].done = 123 * time.Second
	for i := 120; i < 360; i++ {
		slots[i].err = "unavailable"
		slots[i].token = ""
	}
	slots[121].skip = "busy"
	r, e := recovery(f, "a", "gateway1", 1000, slots[60:], samples)
	if e != nil || r.RecoveryMS != -1 || r.Down != 0 || r.Failures != 238 || r.Unsent != 1 {
		t.Fatal(r, e)
	}
}

func TestCapacityDirectConfirmation(t *testing.T) {
	if !(auditResult{Confirmed: 2}).fullyConfirmed(2) {
		t.Fatal("complete audit rejected")
	}
	for _, a := range []auditResult{
		{Confirmed: 1}, {Confirmed: 2, Lost: 1}, {Confirmed: 2, Invalid: 1},
		{Confirmed: 2, MissingAfterError: 1}, {Confirmed: 2, Unconfirmed: 1},
	} {
		if a.fullyConfirmed(2) {
			t.Fatal("accepted", a)
		}
	}
}
