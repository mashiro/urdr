//go:build densesystem

package main

import "testing"

func TestHybridWorkingSet(t *testing.T) {
	for _, trial := range []struct {
		duration string
		blocks   int
	}{{"medium", 8}, {"steady", 24}, {"sustained", 40}, {"minute", 56}} {
		for _, wide := range []bool{false, true} {
			streams, updates, block := hybridShape(true, trial.duration, wide)
			want := 256
			if wide {
				want = 4096
			}
			if streams != want || block != 32768 || streams*updates != trial.blocks*block {
				t.Fatal(trial, streams, updates, block)
			}
			last := make([]int, streams)
			for k := range trial.blocks {
				for w := range 256 {
					for i := w; i < block; i += 256 {
						id, v := hybridAppend(k*block+i, streams)
						if id%256 != w || v != last[id]+1 {
							t.Fatal("wrong writer or version", id, w, v, last[id])
						}
						last[id] = v
					}
				}
			}
			for _, v := range last {
				if v != updates {
					t.Fatal("lost updates", v)
				}
			}
		}
	}
	if s, n, b := hybridShape(false, "", false); s != 512 || n != 128 || b != 65536 {
		t.Fatal(s, n, b)
	}
}
