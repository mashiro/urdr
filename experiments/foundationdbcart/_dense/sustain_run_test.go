//go:build densesystem

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func emitStage(tag string, value any) {
	b, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	fmt.Println(tag, string(b))
}

// sustainedRun offers one fixed rate. The supervisor owns the external fault.
func sustainedRun(t *testing.T, g *gateway, db *pgxpool.Pool, apps []string) {
	rate, err := strconv.Atoi(os.Getenv("SYSTEM_RATE"))
	trial, target := os.Getenv("SYSTEM_TRIAL"), os.Getenv("SYSTEM_TARGET")
	if err != nil || rate < 1 || rate > 8192 || trial == "" {
		t.Fatal("invalid sustained trial")
	}
	if target != "" {
		if _, err := os.Stat("loss.json"); !os.IsNotExist(err) {
			t.Fatal("expected fresh supervisor file path")
		}
	}
	sysCLI(t, "status json")
	slots := make([]sysSlot, 360*rate)
	for i := range slots {
		slots[i].id = fmt.Sprintf("cart%06d", i)
		slots[i].due = arrival(i, rate)
	}
	client := &http.Client{Timeout: 3 * time.Second}
	sem := make(chan struct{}, 2048)
	var requests, monitor sync.WaitGroup
	samples := make([]ackSample, 0, 360)
	stop := make(chan struct{})
	start := time.Now()
	fmt.Println("SUSTAIN", trial, os.Getenv("SYSTEM_ARM"), rate, "startUnixMS", start.UnixMilli(), "target", target)
	monitor.Go(func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				if a, e := sysProgress(g, start); e == nil {
					samples = append(samples, a)
				}
			}
		}
	})
	for i := range slots {
		s := &slots[i]
		time.Sleep(time.Until(start.Add(s.due)))
		if expired(s.due, time.Since(start)) {
			s.skip = "late"
			continue
		}
		select {
		case sem <- struct{}{}:
			requests.Go(func() {
				defer func() { <-sem }()
				if expired(s.due, time.Since(start)) {
					s.skip = "late"
					return
				}
				sysSend(client, apps[i%len(apps)], start, s)
				if s.err != "" {
					s.err = "request failed"
				}
			})
		default:
			s.skip = "busy"
		}
	}
	time.Sleep(time.Until(start.Add(testEnd)))
	boundary := time.Now()
	close(stop)
	requests.Wait()
	monitor.Wait()
	// Drain starts at the planned end and includes settlement of outstanding requests.
	var drain time.Duration = -1
	var settled ackSample
	for {
		a, e := sysProgress(g, start)
		elapsed := time.Since(start) - testEnd
		if e == nil && a.Committed == a.Acked {
			settled = a
			drain = elapsed
			break
		}
		if elapsed >= 30*time.Second {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	warm, m := cohort(slots[:60*rate], warmEnd), cohort(slots[60*rate:], testEnd)
	b := trend(samples)
	emitStage("WARM", warm)
	emitStage("MEASURE", m)
	for minute := range 5 {
		from := (minute + 1) * 60 * rate
		emitStage(fmt.Sprintf("MINUTE%d", minute+1), cohort(slots[from:from+60*rate], time.Duration(minute+2)*time.Minute))
	}
	emitStage("BACKLOG", b)
	fmt.Println("DRAIN ns", drain.Nanoseconds())
	if target != "" {
		var f lossRecord
		data, e := os.ReadFile("loss.json")
		if e != nil || json.Unmarshal(data, &f) != nil {
			t.Error("missing or invalid loss.json", e)
		} else {
			drift := boundary.UnixMilli() - start.UnixMilli() - boundary.Sub(start).Milliseconds()
			emitStage("SUPERVISOR", f)
			r, e := recovery(f, trial, target, start.UnixMilli(), slots[60*rate:], samples)
			if e != nil || drift > f.UncertaintyMS || drift < -f.UncertaintyMS {
				t.Error("fault timing invalid", e, drift)
			} else {
				emitStage("OUTAGE", r)
				if r.Before == 0 || r.Down == 0 || !r.ACKAdvanced {
					t.Error("continuity unverified")
				}
			}
		}
	}
	if drain < 0 {
		t.Fatal("no settled checkpoint within budget; audit inconclusive")
	}
	a := sustainedAudit(t, g, db, slots)
	emitStage("DURABLE", a)
	after, e := sysProgress(g, start)
	if e != nil || after.Committed != settled.Committed || after.Acked != settled.Acked || uint64(a.Confirmed-a.Lost+a.Unconfirmed) != after.Committed {
		t.Fatal("unstable audit", after, e)
	}
	if !qualified(warm, m, b, drain, a) {
		t.Error("sustained gate failed")
	}
	sysCLI(t, "status json")
}
