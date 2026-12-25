package urdr

import (
	"context"
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestDestinationReducesAttemptsAndRecoversInStages(t *testing.T) {
	now := time.Unix(1, 0)
	d := NewDestination(4, 8)
	take := func() uint64 {
		t.Helper()
		g, wait := d.start(func() time.Time { return now })
		if wait != 0 {
			t.Fatalf("refused for %s", wait)
		}
		return g
	}
	deny := func() {
		t.Helper()
		if _, wait := d.start(func() time.Time { return now }); wait <= 0 {
			t.Fatal("admitted another call")
		}
	}
	first := take()
	for range 3 {
		take()
	}
	deny()
	d.finish(now, first, true)
	// Success of calls already in progress does not lift the pause.
	for range 3 {
		d.finish(now, first, false)
	}
	deny()
	now = now.Add(time.Second)
	probe := take()
	deny()
	d.finish(now, probe, true)
	deny()
	now = now.Add(2 * time.Second)
	probe = take()
	deny()
	d.finish(now, probe, false)
	left, right := take(), take()
	deny()
	d.finish(now, left, false)
	d.finish(now, right, false)
	for range 4 {
		take()
	}
	deny()
}

func TestDestinationBoundsEverySecond(t *testing.T) {
	d := NewDestination(1, 2)
	now := time.Unix(1, 900000000)
	for range 2 {
		g, wait := d.start(func() time.Time { return now })
		if wait != 0 {
			t.Fatal(wait)
		}
		d.finish(now, g, false)
	}
	if _, wait := d.start(func() time.Time { return now.Add(time.Second - time.Nanosecond) }); wait != time.Nanosecond {
		t.Fatal(wait)
	}
	if _, wait := d.start(func() time.Time { return now.Add(time.Second) }); wait != 0 {
		t.Fatal(wait)
	}
}

func TestRateLimitReturnsTheGrantWithoutReportingAHandlerFailure(t *testing.T) {
	d := NewDestination(1, 1)
	d.start(time.Now)
	r := &reactor{destination: d, batch: func(context.Context, []store.Record) (int, error) {
		t.Fatal("reached handler while at capacity")
		return 0, nil
	}}
	progress, err := r.deliverCell(t.Context(), []store.Record{{Position: "a"}}, &v.PullDeliveryResponse{})
	if err != nil || progress.outage == nil || len(progress.errs) != 0 || progress.through != "" {
		t.Fatalf("progress %+v, error %v", progress, err)
	}
}
