//go:build denseprofile

package main

import (
	"testing"
	"time"
)

func TestVarianceBins(t *testing.T) {
	v := newTimeline(time.Unix(0, 0))
	v.record(time.Unix(0, 999999999), "ack0", 10)
	v.record(time.Unix(1, 0), "ack0", 20)
	if v.rows[0]["ack0"][0] != 10 || v.rows[1]["ack0"][0] != 20 {
		t.Fatal(v.rows)
	}
}
