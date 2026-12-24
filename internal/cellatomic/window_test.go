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

// TestADeadlineDoesNotExtendTheRetentionAtWill sends requests with a time far
// ahead to a Cell that forgets.
func TestADeadlineDoesNotExtendTheRetentionAtWill(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, retention := range []time.Duration{10 * time.Second, time.Hour} {
		for ahead := time.Duration(0); ahead < 3*time.Hour; ahead += 10 * time.Second {
			r := v.CommitDecisionRequest_builder{Prepared: true, DecideBefore: timestamppb.New(now.Add(ahead))}.Build()
			expires, err := OutcomeExpiry(r, now, retention)
			if kept := expires.Sub(now); err == nil && kept > retention+ClockSkew {
				t.Errorf("an outcome is kept for %v with a retention of %v", kept, retention)
			}
			want := ""
			switch {
			case ahead == 0:
				want = ResendUndecidedReason
			case ahead > retention+ClockSkew:
				want = RetentionTooShortReason
			}
			if got := ReasonOf(err); got != want {
				t.Errorf("%v ahead of a retention of %v: %q (%v), want %q", ahead, retention, got, err, want)
			}
		}
	}
}
