package celltest

import (
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Loss removes a part of what a storage keeps about the subscriber "list", as a
// damaged backup can.
type Loss struct {
	Marker func()
	Lane   func(shard int)
	// Reach gives every lane a generation. A marker that was made again while the
	// clock was ahead leaves such lanes behind.
	Reach func(generation uint64)
}

// CheckGenerations loses the marker of a subscriber. Its deliveries and its
// marker must agree on the generation afterwards, because a failure counts only
// in that of the marker. A lost lane ends the subscriber. For each subtest, open
// must return a new and empty Storage.
func CheckGenerations(t *testing.T, open func(*testing.T) (Storage, Loss)) {
	t.Helper()
	for _, marker := range []bool{false, true} {
		for _, restore := range []bool{false, true} {
			t.Run(fmt.Sprintf("marker lost %v/restore %v", marker, restore), func(t *testing.T) {
				t.Parallel()
				s, loss := open(t)
				checkGeneration(t, s, restore, marker, loss)
			})
		}
	}
	t.Run("clock", func(t *testing.T) {
		t.Parallel()
		s, loss := open(t)
		checkGenerationClock(t, s, loss)
	})
	t.Run("lost lane", func(t *testing.T) {
		t.Parallel()
		s, loss := open(t)
		checkLostLane(t, s, loss)
	})
	t.Run("unstarted", func(t *testing.T) {
		t.Parallel()
		s, loss := open(t)
		checkUnstartedGeneration(t, s, loss)
	})
}

const generationVersion = 3

func every(int) bool { return true }

// failing pulls a grant of the subscriber "list" and fails its first event.
func (w *writer) failing(text string) (*v.PullDeliveryResponse, string) {
	w.t.Helper()
	d, err := w.PullDelivery(w.t.Context(), v.PullDeliveryRequest_builder{Subscriber: "list", HandlerVersion: generationVersion}.Build())
	if err != nil || d.GetSuperseded() {
		w.t.Fatalf("a pull before %q: %v, %v", text, d, err)
	}
	if d.GetGrant().GetGrantId() == "" {
		return d, ""
	}
	at := d.GetGrant().GetRecords()[0].GetPosition()
	if _, err := w.Ack(w.t.Context(), v.AckRequest_builder{Subscriber: "list", GrantId: d.GetGrant().GetGrantId(),
		Blocked: v.ParkedEvent_builder{Position: at, Error: text}.Build()}.Build()); err != nil {
		w.t.Fatal(err)
	}
	return d, at
}

// passAll acknowledges every event for the subscriber "list".
func (w *writer) passAll() {
	w.t.Helper()
	ctx := w.t.Context()
	for {
		d, err := w.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "list", HandlerVersion: generationVersion}.Build())
		if err != nil {
			w.t.Fatal(err)
		}
		if d.GetGrant().GetGrantId() == "" {
			return
		}
		if _, err := w.Ack(ctx, v.AckRequest_builder{Subscriber: "list", GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *writer) generation() uint64 {
	w.t.Helper()
	control, err := w.GetState(w.t.Context(), v.GetStateRequest_builder{Subscriber: "list"}.Build())
	if err != nil {
		w.t.Fatal(err)
	}
	return control.GetGeneration()
}

// checkFailures fails the first event of the shards that want names, and gives
// it up as a worker does. fresh tells that every failure from before is outdated,
// also on the other shards.
func (w *writer) checkFailures(want func(shard int) bool, fresh bool) {
	w.t.Helper()
	ctx := w.t.Context()
	left := map[int]bool{}
	for j := range w.Shards() {
		if want(j) {
			left[j] = true
		}
	}
	w.failOn(left, "new", func(d *v.PullDeliveryResponse, at string) {
		if len(d.GetFailures()) > 0 {
			w.t.Errorf("a failure from before counts at %s: %v", at, failureOf(d))
		}
		if got := w.generation(); d.GetGeneration() != got {
			w.t.Errorf("a delivery has generation %d, the marker %d", d.GetGeneration(), got)
		}
		f, err := w.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "list"}.Build())
		if err != nil || !f.HasFailure() || fresh && f.GetFailure().GetError() != "new" {
			w.t.Errorf("listed %v, %v; want the new failure", f, err)
		}
		if _, err := w.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "list", Position: at, Actor: "worker", Generation: new(d.GetGeneration())}.Build()); err != nil {
			w.t.Errorf("giving up the event at %s: %v", at, err)
		}
	})
}

// failOn fails the first event of every shard in left, and calls each after it.
func (w *writer) failOn(left map[int]bool, text string, each func(d *v.PullDeliveryResponse, at string)) {
	w.t.Helper()
	for tries := 0; len(left) > 0; tries++ {
		if tries > 100 {
			w.t.Fatalf("the shards %v got no grant", left)
		}
		d, at := w.failing(text)
		if at == "" {
			time.Sleep(20 * time.Millisecond) // Another shard waits for its retry.
			continue
		}
		j, err := w.ShardOf(at)
		if err != nil {
			w.t.Fatal(err)
		}
		if left[j] {
			delete(left, j)
			each(d, at)
		}
	}
}

func checkGeneration(t *testing.T, s Storage, restore, marker bool, loss Loss) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	ids := w.everyShard()
	start := v.StartSubscriberRequest_builder{HandlerVersion: generationVersion}
	again := func() {
		if _, err := w.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build()); err != nil {
			t.Fatal(err)
		}
		w.resume("list")
	}
	w.start("list", start)
	again()
	for range 2 { // The second round loses what the first one made again.
		again()
		w.passAll()
		for _, id := range ids {
			w.commit(writes{id, 1})
		}
		for range w.Shards() {
			if _, at := w.failing("old"); at == "" {
				t.Fatal("a shard got no grant")
			}
		}
		before := w.generation()
		if marker {
			loss.Marker()
		}
		if restore {
			r.restart()
			heads, next := w.heads, w.next
			w = r.open()
			w.heads, w.next = heads, next
		}
		w.start("list", start)
		switch {
		case restore:
			if d, err := w.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "list", HandlerVersion: generationVersion}.Build()); err != nil || d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
				t.Fatal("a pull before the resume:", d, err)
			}
			_, err := w.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build())
			wantCode(t, "another pause", err, connect.CodeFailedPrecondition)
			w.resume("list")
		case marker:
			again() // Nobody but an operator repairs a lost marker.
		default:
			continue
		}
		if got := w.generation(); got <= before {
			t.Fatalf("generation %d after %d", got, before)
		}
		w.checkFailures(every, true)
	}
}

// everyShard commits an event of another stream on each shard.
func (w *writer) everyShard() map[int]string {
	w.t.Helper()
	ids := map[int]string{}
	for i := 0; len(ids) < w.Shards(); i++ {
		id := fmt.Sprintf("s%d", i)
		w.commit(writes{id, 1})
		j, err := w.ShardOf(w.records(id)[0].GetPosition())
		if err != nil {
			w.t.Fatal(err)
		}
		ids[j] = id
	}
	return ids
}

// checkLostLane loses one lane of a subscriber that has started. Nobody can
// choose another position for it, and a new name starts as usual.
func checkLostLane(t *testing.T, s Storage, loss Loss) {
	ctx := t.Context()
	r := restored{s, t}
	w := r.open()
	w.everyShard()
	w.start("list", v.StartSubscriberRequest_builder{HandlerVersion: generationVersion})
	loss.Lane(0)
	for _, req := range []v.StartSubscriberRequest_builder{
		{Subscriber: "list", HandlerVersion: generationVersion},
		{Subscriber: "list", HandlerVersion: generationVersion, FromNow: new(true)},
		{Subscriber: "copy", FromSubscriber: new("list")},
	} {
		_, err := w.StartSubscriber(ctx, req.Build())
		wantCode(t, fmt.Sprintf("a start of %q", req.Subscriber), err, connect.CodeDataLoss)
	}
	w.start("fresh", v.StartSubscriberRequest_builder{})
	for left := w.Shards(); left > 0; left-- {
		d, err := w.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "fresh"}.Build())
		if err != nil || len(d.GetGrant().GetRecords()) == 0 {
			t.Fatal("a new name:", d, err)
		}
	}
}

// checkGenerationClock loses the marker again and again while the lanes are ahead
// of the clock.
func checkGenerationClock(t *testing.T, s Storage, loss Loss) {
	r := restored{s, t}
	w := r.open()
	w.commit(writes{"a", 1})
	at, err := w.ShardOf(w.records("a")[0].GetPosition())
	if err != nil {
		t.Fatal(err)
	}
	start := v.StartSubscriberRequest_builder{HandlerVersion: generationVersion}
	w.start("list", start)
	reached := uint64(time.Now().Add(time.Hour).UnixMicro())
	loss.Reach(reached)
	for range 3 {
		if d, _ := w.failing("old"); d.GetGeneration() != reached {
			t.Fatalf("a delivery has generation %d, want %d", d.GetGeneration(), reached)
		}
		loss.Marker()
		r.restart()
		w = r.open()
		w.start("list", start)
		w.resume("list")
		got := w.generation()
		if got <= reached {
			t.Fatalf("generation %d after %d", got, reached)
		}
		reached = got
		f, err := w.ReadFailure(t.Context(), v.ReadFailureRequest_builder{Subscriber: "list"}.Build())
		if err != nil || f.HasFailure() {
			t.Fatalf("a failure from before counts: %v, %v", f, err)
		}
	}
	w.checkFailures(func(j int) bool { return j == at }, true)
}

// checkUnstartedGeneration pauses a subscriber before its first start.
func checkUnstartedGeneration(t *testing.T, s Storage, loss Loss) {
	r := restored{s, t}
	w := r.open()
	w.commit(writes{"a", 1})
	at, err := w.ShardOf(w.records("a")[0].GetPosition())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := w.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build()); err != nil {
			t.Fatal(err)
		}
		w.resume("list")
	}
	loss.Lane(0)
	r.restart()
	w = r.open()
	for j := 1; j < w.Shards(); j++ {
		loss.Lane(j)
	}
	w.held("list")
	w.resume("list")
	w.start("list", v.StartSubscriberRequest_builder{HandlerVersion: generationVersion})
	w.checkFailures(func(j int) bool { return j == at }, true)
}
