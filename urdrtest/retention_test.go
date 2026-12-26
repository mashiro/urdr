package urdrtest_test

import (
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// TestAShorterRetentionKeepsWhatWasStored has a process with a longer retention
// record an outcome that one with a shorter retention reads.
func TestAShorterRetentionKeepsWhatWasStored(t *testing.T) {
	now := time.Now()
	former := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{OutcomeRetention: time.Hour})
	former.SetClock(func() time.Time { return now })
	next, err := former.ReopenWithRetention(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := former.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		after time.Duration
		kept  bool
	}{{50 * time.Minute, true}, {70 * time.Minute, false}} {
		now = now.Add(c.after)
		found, err := next.LookupDecision(t.Context(), v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k"}.Build())
		if err != nil || found.HasOutcome() != c.kept {
			t.Errorf("%v later the outcome is there = %v, %v; want %v", c.after, found.HasOutcome(), err, c.kept)
		}
	}
}
