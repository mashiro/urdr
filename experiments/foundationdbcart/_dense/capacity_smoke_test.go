//go:build densesystem

package main

import (
	"os"
	"testing"
	"time"
)

// TestCapacitySmokeAudit accepts exactly one k6 result on a disposable empty
// fixture. This exercises the real handoff and audit without a capacity run.
func TestCapacitySmokeAudit(t *testing.T) {
	if os.Getenv("ROLE") != "smoke-audit" {
		t.Skip()
	}
	g, err := open("shop", "cart", "shop-1", 64)
	if err != nil {
		t.Fatal(err)
	}
	db := systemDB(t)
	input, start, conn := k6Stage(t, 1, seedCount)
	defer conn.Close()
	slots, err := readK6(input, 1, seedCount, 1)
	if err != nil || slots[0].token == "" {
		t.Fatal(err, slots)
	}
	for {
		sample, err := sysProgress(g, start)
		if err == nil && sample.Committed == 1 && sample.Acked == 1 {
			break
		}
		if time.Since(start) > 10*time.Second {
			t.Fatal("ACK timeout", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	audit := indexedAudit(t, g, db, slots, func(id string) int { return capacityIndex(id) - seedCount })
	emitStage("DURABLE", audit)
	if audit.Confirmed != 1 || audit.Lost+audit.Invalid != 0 {
		t.Fatal(audit)
	}
	sample, err := sysProgress(g, start)
	if err != nil || sample.Committed != 1 || sample.Acked != 1 {
		t.Fatal(sample, err)
	}
}
