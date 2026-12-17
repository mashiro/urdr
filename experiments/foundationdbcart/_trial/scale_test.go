package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

func synthetic(t *testing.T, n int, emit func(auditRow)) {
	t.Helper()
	marshal := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, kind := range []byte{'L', 'e', 'h', 'o', 'r'} {
		for i := 1; i <= n; i++ {
			id := fmt.Sprintf("%032x", (i-1)/10)
			version := uint64((i-1)%10 + 1)
			sku := fmt.Sprintf("g0-sku-%d-%d", 1+(i-1)/10%256, i%3)
			stamp := binary.BigEndian.AppendUint64(nil, uint64(i))
			stamp = append(stamp, 0, 0)
			row := auditRow{Kind: kind}
			switch kind {
			case 'L', 'e':
				data := marshal(load.ItemAdded_builder{Sku: sku, Quantity: 1}.CartEvent())
				rec := marshal(v.ClusterRecord_builder{
					StreamId: id, Version: version,
					RecordedMicros: 1800000000000000 + int64(i),
					Command:        "urdrtest.load.v1.LoadService/AddItem",
					Event:          v.DecidedEvent_builder{EventCase: "item_added", Data: data}.Build(),
				}.Build())
				if kind == 'L' {
					row.Key = append([]byte{'L'}, stamp...)
					row.Value = rec
				} else {
					row.Key = history(id, version)
					row.Value = append(stamp, rec...)
				}
			case 'h':
				if version != 10 {
					continue
				}
				row.Key = head(id)
				row.Value = binary.BigEndian.AppendUint64(nil, version)
			case 'o':
				row.Key = outcome(id, fmt.Sprintf("command-%022d", i))
				row.Value = append(append(stamp, make([]byte, 32)...), marshal(v.CommitDecisionResponse_builder{Version: version}.Build())...)
			case 'r':
				row.Pos = position(id, version, stamp)
				row.Cart = id
				row.Version = version
				row.SKU = sku
				row.Quantity = 1
			}
			emit(row)
		}
	}
}

func TestSyntheticAudit(t *testing.T) {
	if os.Getenv("AUDIT_N") == "" {
		t.Skip("set AUDIT_N")
	}
	n, err := strconv.Atoi(os.Getenv("AUDIT_N"))
	if err != nil || n <= 0 || n%10 != 0 || n > 1000000 {
		t.Fatal("invalid size")
	}
	start := time.Now()
	var peak uint64
	sample := func() {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		peak = max(peak, m.HeapAlloc)
	}
	mode := os.Getenv("AUDIT_MODE")
	c := newComparison()
	var p *partitions
	accept := c.accept
	if mode == "split" {
		p = newPartitions(t)
		accept = p.add
	} else if mode != "memory" || n > 250000 {
		t.Fatal("choose split or memory up to 250k")
	}
	totals := make(map[string]int64)
	rows := 0
	synthetic(t, n, func(row auditRow) {
		if row.Kind == 'r' {
			totals[row.SKU] += int64(row.Quantity)
		}
		if err := accept(row); err != nil {
			t.Fatal(err)
		}
		rows++
		if rows%10000 == 0 {
			sample()
		}
	})
	if p != nil {
		c, err = p.compare(sample)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("partitions=%d scratch=%d", p.used, scratchLimit-p.remaining)
	}
	if err := c.finish(); err != nil {
		t.Fatal(err)
	}
	if err := c.checkTotals(totals); err != nil {
		t.Fatal(err)
	}
	if c.count != n || c.streams != n/10 || c.units != int64(n) {
		t.Fatal("wrong count")
	}
	sample()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s n=%d seconds=%.3f rssKiB=%d heapKiB=%d", mode, n, time.Since(start).Seconds(), usage.Maxrss, peak>>10)
	if usage.Maxrss >= 400*1024 {
		t.Fatal("RSS guard exceeded")
	}
}
