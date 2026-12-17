//go:build densesystem

package main

import (
	"bytes"
	"fmt"

	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const capacityWarm = 10 * time.Second
const capacityEnd = 50 * time.Second

type capacityLag struct {
	Mean              [4]float64
	Count             [4]int
	Peak              uint64
	Complete, Growing bool
}

func capacityTrend(samples []ackSample) capacityLag {
	b := capacityLag{Complete: true}
	prev := ackSample{At: capacityWarm}
	for _, s := range samples {
		if s.At < capacityWarm || s.At >= capacityEnd {
			continue
		}
		if s.At-prev.At > 3*time.Second || s.Acked > s.Committed || s.Committed < prev.Committed || s.Acked < prev.Acked {
			b.Complete = false
		}
		prev = s
		i := (s.At - capacityWarm) / (10 * time.Second)
		b.Count[i]++
		b.Mean[i] += float64(s.Committed - s.Acked)
		b.Peak = max(b.Peak, s.Committed-s.Acked)
	}
	for i, n := range b.Count {
		if n < 9 {
			b.Complete = false
		}
		if n > 0 {
			b.Mean[i] /= float64(n)
		}
	}
	b.Complete = b.Complete && capacityEnd-prev.At <= 3*time.Second
	b.Growing = b.Mean[1] < b.Mean[2] && b.Mean[2] < b.Mean[3] && b.Mean[3]-b.Mean[1] > 10
	return b
}

func capacityStage(t *testing.T, g *gateway, rate, base int) ([]sysSlot, bool) {
	input, start, conn := k6Stage(t, rate, base)
	defer conn.Close()
	var monitor sync.WaitGroup
	samples := make([]ackSample, 0, 360)
	stop := make(chan struct{})

	fmt.Println("STAGE", rate, start.UnixMilli())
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
	var status sync.WaitGroup
	status.Go(func() {
		for _, at := range []time.Duration{10, 30, 49} {
			time.Sleep(time.Until(start.Add(at * time.Second)))
			b, e := exec.Command("fdbcli", "-C", "/tmp/fdb.cluster", "--timeout", "8", "--exec", "status json").Output()
			if e != nil {
				fmt.Println("STATUS_ERROR", e)
				continue
			}
			fmt.Println("STATUS", rate, int(at), string(bytes.ReplaceAll(b, []byte("\n"), nil)))
		}
	})
	slots, err := readK6(input, rate, base, 50*rate)
	if err != nil {
		close(stop)
		monitor.Wait()
		t.Fatal(err)
	}
	time.Sleep(time.Until(start.Add(capacityEnd)))

	close(stop)
	monitor.Wait()
	// Drain starts at the planned end and includes settlement of outstanding requests.
	var drain time.Duration = -1

	for {
		a, e := sysProgress(g, start)
		elapsed := time.Since(start) - capacityEnd
		if e == nil && a.Committed == a.Acked {

			drain = elapsed
			break
		}
		if elapsed >= 100*time.Second {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	status.Wait()
	emitStage("WARM", cohort(slots[:10*rate], capacityWarm))
	emitStage("MEASURE", cohort(slots[10*rate:], capacityEnd))
	for i := range 4 {
		emitStage("TEN", cohort(slots[(i+1)*10*rate:(i+2)*10*rate], time.Duration(i+2)*10*time.Second))
	}
	emitStage("BACKLOG", capacityTrend(samples))
	fmt.Println("DRAIN", drain.Nanoseconds())
	return slots, drain >= 0
}

func TestCapacityRun(t *testing.T) {
	if os.Getenv("ROLE") != "capacity" && os.Getenv("ROLE") != "seed" && os.Getenv("ROLE") != "probe" {
		t.Skip()
	}
	g, e := open("shop", "cart", "shop-1", 64)
	if e != nil {
		t.Fatal(e)
	}
	db := systemDB(t)
	all := capacitySeed(t, g, db)
	if os.Getenv("ROLE") == "seed" {
		return
	}
	initial, err := sysProgress(g, time.Now())
	if err != nil || initial.Committed != seedCount || initial.Acked != seedCount {
		t.Fatal(initial, err)
	}
	if !placement(t, g, all) {
		t.Fatal("seed placement mismatch")
	}
	if os.Getenv("ROLE") == "probe" {
		return
	}
	for _, r := range strings.Split(os.Getenv("SYSTEM_RATES"), ",") {
		rate, err := strconv.Atoi(r)
		if err != nil || rate < 1 || rate > 8192 || len(all)+50*rate > idSpace {
			t.Fatal(r)
		}
		slots, settled := capacityStage(t, g, rate, len(all))
		all = append(all, slots...)
		if !settled {
			t.Error("drain timeout")
			break
		}
	}
	if !placement(t, g, all[seedCount:]) {
		// Finish the audit so the controller can reject this width independently.
		fmt.Println("PLACEMENT_REJECTED workload")
	}
	before, e := sysProgress(g, time.Now())
	if e != nil {
		t.Fatal(e)
	}
	audit := indexedAudit(t, g, db, all, capacityIndex)
	emitStage("DURABLE", audit)
	if os.Getenv("DIRECT") == "1" && !audit.fullyConfirmed(len(all)) {
		t.Error("incomplete direct workload", audit)
	}
	after, e := sysProgress(g, time.Now())
	if e != nil || before.Committed != after.Committed || after.Acked != after.Committed || before.Acked != after.Acked || uint64(audit.Confirmed-audit.Lost+audit.Unconfirmed) != after.Committed || audit.Lost+audit.Invalid != 0 {
		t.Fatal("audit mismatch", before, after, e)
	}
}
