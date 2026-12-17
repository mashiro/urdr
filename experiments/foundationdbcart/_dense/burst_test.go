//go:build densesystem

package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestCapacityBurst measures HTTP and durable completion of the same finite
// workload. Each client waits for its reply before sending the next command.
func TestCapacityBurst(t *testing.T) {
	if os.Getenv("ROLE") != "burst" {
		t.Skip()
	}
	g, err := open("shop", "cart", "shop-1", 64)
	if err != nil {
		t.Fatal(err)
	}
	db := systemDB(t)
	slots := capacitySeed(t, g, db)
	const count = 160000
	const clients = 64
	slots = append(slots, make([]sysSlot, count)...)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 2 * clients}}
	defer client.CloseIdleConnections()
	var next atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for range clients {
		wg.Go(func() {
			for range count / clients {
				i := seedCount + int(next.Add(1)) - 1
				at := time.Now()
				id := capacityID(i)
				res, e := client.Post("http://127.0.0.1:8080/add/"+id, "text/plain", nil)
				if e != nil {
					t.Error(e)
					return
				}
				b, e := io.ReadAll(res.Body)
				res.Body.Close()
				if e != nil || res.StatusCode != http.StatusOK || len(b) == 0 {
					t.Errorf("AddItem %s: HTTP %d, %q, %v", id, res.StatusCode, b, e)
					return
				}
				slots[i] = sysSlot{id: id, token: string(b), done: time.Since(at)}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	if t.Failed() {
		t.FailNow()
	}
	p, err := sysProgress(g, start)
	if err != nil || p.Committed != uint64(len(slots)) || p.Acked > p.Committed {
		t.Fatal(p, err)
	}
	outstanding := p.Committed - p.Acked
	for p.Committed != p.Acked {
		if time.Since(start)-elapsed > time.Minute {
			t.Fatal("drain timeout", p)
		}
		time.Sleep(200 * time.Millisecond)
		p, err = sysProgress(g, start)
		if err != nil || p.Committed != uint64(len(slots)) || p.Acked > p.Committed {
			t.Fatal(p, err)
		}
	}
	settled := time.Since(start)
	latencies := make([]time.Duration, count)
	for i, s := range slots[seedCount:] {
		latencies[i] = s.done
	}
	slices.Sort(latencies)
	audit := indexedAudit(t, g, db, slots, capacityIndex)
	emitStage("DURABLE", audit)
	if !audit.fullyConfirmed(len(slots)) {
		t.Fatal(audit)
	}
	fmt.Printf("BURST commands=%d clients=%d http_s=%.4f rate=%.2f p95_us=%d p99_us=%d outstanding=%d settled_s=%.4f acked=%d\n", count, clients, elapsed.Seconds(), count/elapsed.Seconds(), latencies[count*95/100-1].Microseconds(), latencies[count*99/100-1].Microseconds(), outstanding, settled.Seconds(), p.Acked)
}
