package celltest

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// RunRetention checks how long a Cell decides a prepared request and keeps
// its outcome. For each subtest, open must return a fresh Cell that keeps the
// outcomes of commands with an ID for the retention, or forever when it is 0.
func RunRetention(t *testing.T, open func(t *testing.T, retention time.Duration) urdr.Cell) {
	t.Helper()
	t.Run("forever", func(t *testing.T) { checkWindow(t, open(t, 0), 0) })
	t.Run("a-day", func(t *testing.T) { checkWindow(t, open(t, 24*time.Hour), 24*time.Hour) })
	t.Run("until-decide-before", func(t *testing.T) { checkKeptUntilDecideBefore(t, open(t, 10*time.Second)) })
}

// windowedCommand is a command on one stream, or on two.
type windowedCommand struct {
	c    urdr.Cell
	pair bool
}

func (w windowedCommand) decision(stream, id string, prepared bool, before time.Time) *v.CommitDecisionRequest {
	r := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: id, Prepared: prepared,
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
	if !before.IsZero() {
		r.SetDecideBefore(timestamppb.New(before))
	}
	return r
}

// commit decides on streams of its own, so that nothing but the window can
// refuse it.
func (w windowedCommand) commit(t *testing.T, id string, prepared bool, before time.Time) (replayed bool, err error) {
	t.Helper()
	if w.pair {
		out, err := w.c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
			w.decision(id+"-1", id, prepared, before), w.decision(id+"-2", id, prepared, before),
		}}.Build())
		return out.GetReplayed(), err
	}
	out, err := w.c.CommitDecision(t.Context(), w.decision(id+"-1", id, prepared, before))
	return out.GetReplayed(), err
}

func (w windowedCommand) lookup(t *testing.T, id string, before time.Time) (found bool, err error) {
	t.Helper()
	r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: id + "-1", Command: "add", CommandId: id}.Build()
	if !before.IsZero() {
		r.SetDecideBefore(timestamppb.New(before))
	}
	if w.pair {
		out, err := w.c.LookupAtomic(t.Context(), v.LookupAtomicRequest_builder{First: r, SecondStreamType: "cart", SecondStreamId: id + "-2"}.Build())
		return out.HasOutcome(), err
	}
	out, err := w.c.LookupDecision(t.Context(), r)
	return out.HasOutcome(), err
}

func (w windowedCommand) written(t *testing.T, id string) uint64 {
	t.Helper()
	h, err := w.c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id + "-1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return h.GetThroughVersion()
}

func checkWindow(t *testing.T, c urdr.Cell, retention time.Duration) {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	id := identityOf(t, c)
	if id.HasDecideBefore() != (retention > 0) {
		t.Fatalf("decide_before = %v with a retention of %v", id.GetDecideBefore(), retention)
	}
	if left := time.Until(id.GetDecideBefore().AsTime()); retention > 0 && (left < retention-time.Minute || left > retention+time.Minute) {
		t.Errorf("a new request may be decided for %v, want %v", left, retention)
	}
	now := time.Now()
	past, ended := now.Add(-2*cellatomic.ClockSkew), now.Add(-10*time.Second)
	soon, later := now.Add(time.Hour), now.Add(retention+time.Hour)
	// Only after past has every process stopped to decide the request. The
	// others may still be decided, by another process or later.
	forgets := ""
	if retention > 0 {
		forgets = cellatomic.ResendUndecidedReason
	}
	for _, w := range []windowedCommand{{c, false}, {c, true}} {
		name := "one-stream"
		if w.pair {
			name = "two-streams"
		}
		t.Run(name, func(t *testing.T) {
			for _, r := range []struct {
				id       string
				prepared bool
				before   time.Time
				refused  string
			}{
				{"plain", false, time.Time{}, ""},
				{"lasting", true, time.Time{}, forgets},
				{"past", true, past, cellatomic.ResendExpiredReason},
				{"ended", true, ended, cellatomic.ResendUndecidedReason},
				{"soon", true, soon, ""},
				{"later", true, later, forgets},
			} {
				id := name + "-" + r.id
				_, err := w.commit(t, id, r.prepared, r.before)
				if r.refused != "" {
					wantReason(t, err, r.refused)
				} else if err != nil {
					t.Errorf("%s: %v", r.id, err)
				}
				if wrote := w.written(t, id) > 0; wrote != (r.refused == "") {
					t.Errorf("%s: wrote = %v, refused = %q", r.id, wrote, r.refused)
				}
				if r.refused != "" {
					continue
				}
				// A recorded outcome answers at any time.
				if replayed, err := w.commit(t, id, r.prepared, r.before); err != nil || !replayed {
					t.Errorf("%s again: replayed = %v, %v", r.id, replayed, err)
				}
				if replayed, err := w.commit(t, id, true, past); err != nil || !replayed {
					t.Errorf("%s after its time: replayed = %v, %v", r.id, replayed, err)
				}
				if found, err := w.lookup(t, id, past); err != nil || !found {
					t.Errorf("lookup of %s after its time: %v, %v", r.id, found, err)
				}
			}
			if found, err := w.lookup(t, name+"-none", soon); err != nil || found {
				t.Errorf("lookup of an undecided command = %v, %v", found, err)
			}
			// The outcome may be gone already, so this is no proof that there
			// is none.
			_, err := w.lookup(t, name+"-none", ended)
			wantReason(t, err, cellatomic.ResendUndecidedReason)
			_, err = w.lookup(t, name+"-none", past)
			wantReason(t, err, cellatomic.ResendExpiredReason)
		})
	}
}

// checkKeptUntilDecideBefore prepares a request with a clock that is a second
// and a half ahead. Its outcome must outlast the Cell's own retention until
// the Cell decides the request no more.
func checkKeptUntilDecideBefore(t *testing.T, c urdr.Cell) {
	t.Parallel()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := identityOf(t, c).GetDecideBefore().AsTime().Add(1500 * time.Millisecond)
	commands := map[string]windowedCommand{"one": {c, false}, "two": {c, true}}
	for id, w := range commands {
		if _, err := w.commit(t, id, true, before); err != nil {
			t.Fatal(err)
		}
	}
	// Time is what expires an outcome, so this has to wait for it.
	time.Sleep(time.Until(before) - 500*time.Millisecond)
	for id, w := range commands {
		if replayed, err := w.commit(t, id, true, before); err != nil || !replayed {
			t.Errorf("%s before the end: replayed = %v, %v", id, replayed, err)
		}
	}
	time.Sleep(time.Until(before) + 50*time.Millisecond)
	for id, w := range commands {
		if replayed, err := w.commit(t, id, true, before); err == nil && !replayed {
			t.Errorf("%s ran again after the end", id)
		} else if err != nil {
			wantReason(t, err, cellatomic.ResendUndecidedReason)
		}
		if found, err := w.lookup(t, id, before); err == nil && !found {
			t.Errorf("a lookup says that %s was not decided", id)
		}
		if got := w.written(t, id); got != 1 {
			t.Errorf("%s wrote %d events, want 1", id, got)
		}
	}
}
