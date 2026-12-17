//go:build densesystem

package main

import "testing"

func TestHybridMinute(t *testing.T) {
	if n := hybridUpdates("minute", 512); n != 56*128 || n*256 < 30000*60 {
		t.Fatal(n)
	}
	if hybridUpdates("sustained", 512) != 5120 || hybridUpdates("", 128) != 128 {
		t.Fatal("changed control")
	}
	for i := range 56 {
		if n := hybridWorkers(0, i, "wide"); n != 256 {
			t.Fatal(i, n)
		}
	}
}
