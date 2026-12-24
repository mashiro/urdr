package celltest

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// CheckLostCopies loses lanes of the subscriber "list", which started from the
// subscriber "source". The next start copies the position of the source again, so
// it must also copy what the source has not handled before that position, and
// leave the other lanes alone. For each subtest, open must return a new and empty
// Storage.
func CheckLostCopies(t *testing.T, open func(*testing.T) (Storage, Loss)) {
	t.Helper()
	for _, all := range []bool{false, true} {
		for _, when := range []string{"at once", "after a pause", "in another epoch"} {
			t.Run(fmt.Sprintf("%s/all %v", when, all), func(t *testing.T) {
				t.Parallel()
				s, loss := open(t)
				checkLostCopy(t, s, all, when, loss)
			})
		}
	}
	t.Run("refused", func(t *testing.T) {
		t.Parallel()
		s, loss := open(t)
		checkRefusedCopy(t, s, loss)
	})
}

// outcome is what a worker does with one event.
type outcome int

const (
	handle outcome = iota
	park
	block
)

// work handles the grants of a subscriber until it has handled the wanted
// events, named by stream and version, and has blocked its shard at the event to
// block. It returns the events that an operator had skipped. Failed events wait
// for the next generation or for an operator.
func (w *writer) work(name string, outcomes map[string]outcome, want ...string) (skipped []string) {
	w.t.Helper()
	ctx := w.t.Context()
	var handled []string
	blocks := slices.Contains(slices.Collect(maps.Values(outcomes)), block)
	done := func() bool { return len(handled) >= len(want) && !blocks }
	for deadline := time.Now().Add(20 * time.Second); ; {
		d, err := w.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, MaxParked: 9}.Build())
		if done() && connect.CodeOf(err) == connect.CodeFailedPrecondition {
			break // A pull without events can report a lost lane.
		}
		if err != nil {
			w.t.Fatal(err)
		}
		if d.GetGrant().GetGrantId() == "" {
			if done() || time.Now().After(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond) // The clock of the storage can be behind.
			continue
		}
		r := v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), MaxRetries: new(uint32(0)), MaxBackoffMillis: 1}
		waits := map[string]bool{}
		for i, rec := range d.GetGrant().GetRecords() {
			event, failed := eventName(rec), v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "broken"}.Build()
			switch {
			case waits[rec.GetStreamId()]:
			case slices.Contains(d.GetSkipped(), uint32(i)):
				skipped = append(skipped, event)
			case outcomes[event] == park:
				waits[rec.GetStreamId()] = true
				r.Park = append(r.Park, failed)
			case outcomes[event] == block:
				r.Blocked = failed
			default:
				handled = append(handled, event)
			}
			if r.Blocked != nil {
				break
			}
			r.ThroughPosition = rec.GetPosition()
		}
		if r.Blocked == nil {
			r.ThroughPosition = ""
		}
		if _, err := w.Ack(ctx, r.Build()); err != nil {
			w.t.Fatal(err)
		}
		if r.Blocked != nil {
			blocks = false
			if done() {
				break // The shard may be due again at once.
			}
		}
	}
	slices.Sort(handled)
	if blocks || !slices.Equal(handled, want) {
		w.t.Fatalf("%s handled %q, want %q", name, handled, want)
	}
	return skipped
}

func eventName(rec *v.ClusterRecord) string {
	return fmt.Sprintf("%s/%d", rec.GetStreamId(), rec.GetVersion())
}

func (w *writer) parked(name string) map[string]bool {
	w.t.Helper()
	page, err := w.ListParked(w.t.Context(), v.ListParkedRequest_builder{Subscriber: name, Limit: 9}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	out := map[string]bool{}
	for _, f := range page.GetStreams() {
		out[f.GetStreamId()] = true
	}
	return out
}

func (w *writer) passedEvent(name, position string) bool {
	w.t.Helper()
	p, err := w.PassedEvent(w.t.Context(), v.PassedEventRequest_builder{Subscriber: name, Position: position}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	return p.GetPassed()
}

func (w *writer) wantPassed(name, what, token string, want v.PassedResponse_Status) {
	w.t.Helper()
	p, err := w.Passed(w.t.Context(), v.PassedRequest_builder{Subscriber: name, Token: token}.Build())
	if err != nil || p.GetStatus() != want {
		w.t.Errorf("a wait of %s for %s: %v, %v; want %v", name, what, p, err, want)
	}
}

func checkLostCopy(t *testing.T, s Storage, all bool, when string, loss Loss) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	a, b, c := w.streams()
	at := func(id string, version int) string { return positions(w.records(id))[version-1] }
	event := func(id string, version int) string { return fmt.Sprintf("%s/%d", id, version) }
	from := v.StartSubscriberRequest_builder{FromSubscriber: new("source")}

	// The source parks a stream on each shard.
	w.start("source", v.StartSubscriberRequest_builder{})
	firstA, firstB, firstC := w.commit(writes{a, 1}), w.commit(writes{b, 1}), w.commit(writes{c, 1})
	fails := map[string]outcome{event(a, 1): park, event(c, 1): park}
	w.work("source", fails, event(b, 1))
	w.start("list", from)
	w.work("list", nil, sorted(event(a, 1), event(c, 1))...)

	// Then it waits at an event, which an operator may have skipped. The list
	// waits at an event of the other shard.
	w.commit(writes{a, 1})
	w.commit(writes{b, 2})
	secondC := w.commit(writes{c, 1})
	w.work("source", map[string]outcome{event(b, 2): block})
	skip := when != "after a pause"
	if skip {
		if _, err := w.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "source", Position: at(b, 2), Actor: "test"}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	w.work("list", map[string]outcome{event(c, 2): block}, sorted(event(a, 2), event(b, 2), event(b, 3))...)

	j, err := w.ShardOf(at(a, 1))
	if err != nil {
		t.Fatal(err)
	}
	for i := range w.Shards() {
		if all || i == j {
			loss.Lane(i)
		}
	}
	paused := true
	switch when {
	case "at once":
		paused = false
	case "after a pause":
		if _, err := w.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build()); err != nil {
			t.Fatal(err)
		}
	case "in another epoch":
		r.restart()
		heads, next := w.heads, w.next
		w = r.open()
		w.heads, w.next = heads, next
	}
	for range 2 { // The second start changes nothing.
		w.start("list", from)
		want := map[string]bool{a: true}
		if all {
			want[c] = true
		}
		if got := w.parked("list"); !maps.Equal(got, want) {
			t.Errorf("parked %v, want %v", got, want)
		}
		if got := w.parked("source"); !maps.Equal(got, map[string]bool{a: true, c: true}) {
			t.Errorf("the source has %v parked", got)
		}
		for _, one := range []struct {
			id      string
			version int
			want    bool
		}{{a, 1, false}, {a, 2, false}, {b, 1, true}, {b, 2, false}, {b, 3, false}, {c, 1, !all}, {c, 2, false}} {
			if got := w.passedEvent("list", at(one.id, one.version)); got != one.want {
				t.Errorf("passed %s: %v", event(one.id, one.version), got)
			}
		}
		if when == "in another epoch" {
			continue // The tokens are from before.
		}
		w.wantPassed("list", "a parked event", firstA, v.PassedResponse_STATUS_WAITING)
		w.wantPassed("list", "an event that only the source got", firstB, v.PassedResponse_STATUS_OUT_OF_RANGE)
		kept := v.PassedResponse_STATUS_PASSED
		if all {
			kept = v.PassedResponse_STATUS_WAITING
		}
		w.wantPassed("list", "an event of the other shard", firstC, kept)
		w.wantPassed("list", "a failed event", secondC, v.PassedResponse_STATUS_WAITING)
	}
	if paused {
		w.held("list")
		w.resume("list")
	} else if !all {
		// The lane that was not lost still waits at its event.
		f, err := w.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "list", ShardsOnly: true}.Build())
		if err != nil || f.GetFailure().GetPosition() != at(c, 2) || f.GetFailure().GetError() != "broken" {
			t.Errorf("failure %v, %v; want that of %s", f, err, event(c, 2))
		}
	}
	want := []string{event(a, 1), event(a, 2), event(b, 3), event(c, 2)}
	if !skip {
		want = append(want, event(b, 2))
	}
	if all {
		want = append(want, event(c, 1))
	}
	skipped := w.work("list", nil, sorted(want...)...)
	if skip != slices.Equal(skipped, []string{event(b, 2)}) {
		t.Errorf("skipped %q", skipped)
	}
	for id, last := range map[string]int{a: 2, b: 3, c: 2} {
		if !w.passedEvent("list", at(id, last)) {
			t.Errorf("not passed %s", event(id, last))
		}
	}
	if when != "in another epoch" {
		w.wantPassed("list", "an event that was parked", firstA, v.PassedResponse_STATUS_PASSED)
	}
}

// checkRefusedCopy starts a subscriber that lost a lane while its source cannot
// say where to go on.
func checkRefusedCopy(t *testing.T, s Storage, loss Loss) {
	ctx := t.Context()
	w := restored{s, t}.open()
	a, _, c := w.streams()
	w.start("source", v.StartSubscriberRequest_builder{})
	tokenA := w.commit(writes{a, 1})
	w.commit(writes{c, 1})
	w.work("source", map[string]outcome{a + "/1": park}, c+"/1")
	from := v.StartSubscriberRequest_builder{Subscriber: "list", FromSubscriber: new("source")}
	other := from
	other.FromContractId = new("other")
	if _, err := w.StartSubscriber(ctx, from.Build()); err != nil {
		t.Fatal(err)
	}
	w.work("list", nil, a+"/1")
	j, err := w.ShardOf(positions(w.records(a))[0])
	if err != nil {
		t.Fatal(err)
	}
	// A subscriber with all its lanes does not depend on the source.
	if _, err := w.StartSubscriber(ctx, other.Build()); err != nil {
		t.Fatal(err)
	}

	loss.Lane(j)
	_, err = w.StartSubscriber(ctx, other.Build())
	wantCode(t, "a start from another contract", err, connect.CodeFailedPrecondition)
	loss.Source(j)
	_, err = w.StartSubscriber(ctx, from.Build())
	if !cellstate.WaitsForSource(err) {
		t.Fatal("a start from a source without a position:", err)
	}
	// Neither chose a position, and the other lane goes on.
	w.wantPassed("list", "an event of the lost lane", tokenA, v.PassedResponse_STATUS_WAITING)
	w.commit(writes{c, 1})
	w.work("list", nil, c+"/2")

	// The new source has a skip ahead of its position, but nothing parked.
	w.start("source", v.StartSubscriberRequest_builder{})
	w.commit(writes{a, 1})
	w.work("source", map[string]outcome{a + "/1": block}, c+"/2")
	if _, err := w.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "source", Actor: "test"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := w.StartSubscriber(ctx, from.Build()); err != nil {
		t.Fatal(err)
	}
	if skipped := w.work("list", nil, a+"/2"); !slices.Equal(skipped, []string{a + "/1"}) {
		t.Errorf("skipped %q", skipped)
	}
	w.wantPassed("list", "an event of the new lane", tokenA, v.PassedResponse_STATUS_PASSED)
}

func sorted(events ...string) []string {
	slices.Sort(events)
	return events
}
