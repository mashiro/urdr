package cellatomic

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// TestNoProcessDecidesAfterAnotherGaveUp tries every pair of processes whose
// clocks and retentions differ, at every time around the end of a request. A
// request that one of them reports as expired, or whose outcome it removes,
// must not be decided by the other one then or later.
func TestNoProcessDecidesAfterAnotherGaveUp(t *testing.T) {
	const step = 5 * time.Second
	start := time.Unix(1_800_000_000, 0)
	before := start.Add(5 * time.Minute)
	retentions := []time.Duration{0, 10 * time.Second, 4 * time.Minute, 10 * time.Minute}
	request := v.CommitDecisionRequest_builder{Prepared: true, DecideBefore: timestamppb.New(before)}.Build()
	lookup := v.LookupDecisionRequest_builder{DecideBefore: request.GetDecideBefore()}.Build()

	// lastDecided is when a process with a clock that is slow by skew decides
	// the request at the latest, and firstExpiry when an outcome expires at the
	// earliest, by the clock that decided it.
	var lastDecided time.Time
	firstExpiry := start.Add(24 * time.Hour)
	for _, retention := range retentions {
		for now := start; now.Before(before.Add(time.Hour)); now = now.Add(step) {
			expires, err := OutcomeExpiry(request, now.Add(-ClockSkew), retention)
			if err != nil {
				continue
			}
			lastDecided = later(lastDecided, now)
			if !expires.IsZero() && expires.Before(firstExpiry) {
				firstExpiry = expires
			}
		}
	}
	if lastDecided.IsZero() {
		t.Fatal("no process decides the request")
	}
	if firstExpiry.Before(before) {
		t.Errorf("an outcome expires %v before the end of its request", before.Sub(firstExpiry))
	}
	// A purge waits for ClockSkew after the expiry, by its own clock.
	if purged := firstExpiry.Add(ClockSkew); !purged.After(lastDecided) {
		t.Errorf("an outcome is removed at %v and the request decided at %v", purged, lastDecided)
	}
	for _, retention := range retentions {
		for now := start; now.Before(before.Add(time.Hour)); now = now.Add(step) {
			_, err := OutcomeExpiry(request, now, retention)
			if ReasonOf(err) == ResendExpiredReason && !now.After(lastDecided) {
				t.Fatalf("a commit reports the request as expired at %v and it is decided at %v", now.Sub(before), lastDecided.Sub(before))
			}
		}
	}
	for now := start; now.Before(before.Add(time.Hour)); now = now.Add(step) {
		err := CheckLookupWindow(lookup, now)
		if ReasonOf(err) == ResendExpiredReason && !now.After(lastDecided) {
			t.Fatalf("a lookup reports the request as expired at %v and it is decided at %v", now.Sub(before), lastDecided.Sub(before))
		}
		// The outcome expires for this process at firstExpiry, and another one
		// whose clock is ahead removes it by then.
		if err == nil && !now.Before(firstExpiry) {
			t.Fatalf("a lookup reports that nothing was decided at %v, when the outcome may be gone", now.Sub(before))
		}
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// TestAnOutcomeOutlastsItsRequest records requests with every time in Cells with
// every retention.
func TestAnOutcomeOutlastsItsRequest(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, retention := range []time.Duration{0, 10 * time.Second, time.Hour} {
		for ahead := 10 * time.Second; ahead < 3*time.Hour; ahead += 10 * time.Second {
			before := now.Add(ahead)
			r := v.CommitDecisionRequest_builder{Prepared: true, DecideBefore: timestamppb.New(before)}.Build()
			expires, err := OutcomeExpiry(r, now, retention)
			if err != nil {
				t.Fatalf("%v ahead of a retention of %v: %v", ahead, retention, err)
			}
			want := later(now.Add(retention), before)
			if retention == 0 {
				want = time.Time{}
			}
			if !expires.Equal(want) {
				t.Errorf("%v ahead of a retention of %v: the outcome expires at %v, want %v", ahead, retention, expires, want)
			}
		}
		lasting := v.CommitDecisionRequest_builder{Prepared: true}.Build()
		if expires, err := OutcomeExpiry(lasting, now, retention); err != nil || !expires.IsZero() {
			t.Errorf("a request without a time and a retention of %v: %v, %v; want no end", retention, expires, err)
		}
	}
}
