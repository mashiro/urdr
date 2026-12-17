//go:build densesystem

package main

import (
	"strconv"
	"testing"
)

func TestHybridIndexPressure(t *testing.T) {
	d := newDecisionIndex(32)
	d.recent = true
	for i := range 16 {
		d.confirm(strconv.Itoa(i), "new", 1)
	}
	for i := 1; i <= 32; i++ {
		d.confirm("busy", strconv.Itoa(i), uint64(i))
	}
	for i := 1; i <= 32; i++ {
		if d.absent("busy", strconv.Itoa(i), 32) {
			t.Fatal("forgot command", i)
		}
	}
	if !d.absent("busy", "next", 32) {
		t.Fatal("discarded the active stream before it exhausted the budget")
	}
	if d.absent("busy", "next", 33) {
		t.Fatal("missed a peer write")
	}
	if d.size > 32 {
		t.Fatal("over budget", d.size)
	}
}
