//go:build densesystem

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestHybridCells(t *testing.T) {
	for _, n := range []int{1, 2} {
		w := cellWork(n)
		if w.creations*n != 32768 || w.streams*n != 256 || w.block*n != 32768 || w.shards*n != 4 || w.gateways*n != 2 || w.block/w.streams != 128 {
			t.Fatal(w)
		}
	}
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := meetCell(ctx, dir, "missing", 0); err == nil {
		t.Fatal("missing peer")
	}
	if err := meetCell(t.Context(), dir, "missing", 0); err == nil {
		t.Fatal("reused marker")
	}
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			if err := meetCell(t.Context(), dir, "begin", i); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for _, name := range []string{"begin0", "begin1"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}

type cellShare struct{ creations, streams, block, shards, gateways int }

func cellWork(cells int) cellShare {
	return cellShare{32768 / cells, 256 / cells, 32768 / cells, 4 / cells, 2 / cells}
}

// meetCell coordinates measurement boundaries only. Each cell keeps
// its own database, command key space, tokens, replica and progress.
func meetCell(ctx context.Context, dir, phase string, cell int) error {
	path := func(i int) string { return filepath.Join(dir, fmt.Sprintf("%s%d", phase, i)) }
	if err := os.Mkdir(path(cell), 0700); err != nil {
		return err
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path(1 - cell)); err == nil {
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func syncTrial(t *testing.T, phase string) {
	t.Helper()
	id := os.Getenv("HYBRID_CELL")
	if id == "" {
		return
	}
	if id != "0" && id != "1" {
		t.Fatal("invalid cell", id)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	if err := meetCell(ctx, "/sync", phase, int(id[0]-'0')); err != nil {
		t.Fatal(phase, err)
	}
}

func TestHybridScaleOut(t *testing.T) {
	for _, tc := range []struct {
		mode, peer  string
		parts, rate int
	}{
		{"", "", 1, 0}, {"", "0", 2, 0}, {"1", "", 1, 21000},
		{"solo", "", 2, 10500}, {"pair", "0", 2, 10500}, {"pair", "1", 2, 10500},
		{"hot", "0", 2, 15750}, {"hot", "1", 2, 10500},
		{"6144", "0", 2, 6144}, {"6144", "1", 2, 6144},
	} {
		parts, rate := cellSchedule(tc.mode, tc.peer)
		if parts != tc.parts || rate != tc.rate {
			t.Fatal(tc, parts, rate)
		}
		if tc.parts == 2 && cellWork(parts) != cellWork(2) {
			t.Fatal("cell work changed")
		}
	}
}

// cellSchedule selects the workload divisor and the per-cell arrival
// rate. A single small cell keeps exactly the shape of one peer.
func cellSchedule(mode, peer string) (int, int) {
	switch mode {
	case "1":
		return 1, 21000
	case "6144":
		return 2, 6144
	case "solo", "pair":
		return 2, 10500
	case "hot":
		if peer == "0" {
			return 2, 15750
		}
		return 2, 10500
	}
	if peer != "" {
		return 2, 0
	}
	return 1, 0
}
