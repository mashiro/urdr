package main

import (
	"net/http"
	"testing"
	"time"
)

func TestPhaseTotals(t *testing.T) {
	var totals phaseTotals
	for _, d := range []time.Duration{3 * time.Millisecond, 5 * time.Millisecond} {
		totals.record(d)
	}
	if got := totals.take(); got != [3]int64{2, 8000, 5000} {
		t.Fatal(got)
	}
	if got := totals.take(); got != [3]int64{} {
		t.Fatal(got)
	}
}

func TestPhaseRouting(t *testing.T) {
	var p deliveryPhases
	for _, path := range []string{"/x/Pull", "/x/Ack", "/x/Passed"} {
		req, _ := http.NewRequest(http.MethodPost, "http://example.test"+path, nil)
		p.rpc(req, time.Millisecond)
	}
	if p.pull.take()[0] != 1 || p.ack.take()[0] != 1 {
		t.Fatal("unexpected phases")
	}
}
