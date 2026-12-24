package celltest

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// entries counts what a subscriber's shard keeps under a prefix.
func (p *parker) entries(prefix string) []*v.StateEntry {
	p.t.Helper()
	var out []*v.StateEntry
	for j := range p.Shards() {
		err := cellstate.Walk(p.t.Context(), p, j, prefix, func(e *v.StateEntry) error {
			out = append(out, e)
			return nil
		})
		if err != nil {
			p.t.Fatal(err)
		}
	}
	return out
}

// skipped expects a grant that lists its events at these indexes as skipped.
func (p *parker) skipped(d *v.PullDeliveryResponse, want ...uint32) {
	p.t.Helper()
	if !slices.Equal(d.GetSkipped(), want) || d.HasFailure() {
		p.t.Fatalf("skipped %v of %s with failure %v, want %v", d.GetSkipped(), p.events(d), d.GetFailure(), want)
	}
}

// checkGiveUp has a worker give up on the event that it retries. A pause ends
// its right to.
func checkGiveUp(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "gives-up", 1)
	a := p.streams[0]
	p.add(a, 2)
	contract, err := p.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	epoch := contract.GetSourceEpoch()
	giveUp := func(d *v.PullDeliveryResponse) connect.Code {
		p.tick()
		_, err := p.SkipFailure(t.Context(), v.SkipFailureRequest_builder{Subscriber: p.sub, Position: p.at[a][0], Actor: "urdr", Generation: new(d.GetGeneration()), SourceEpoch: epoch}.Build())
		if err == nil {
			return 0
		}
		return connect.CodeOf(err)
	}
	fails := v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}}
	p.acked(p.granted(1, "a1 a2"), fails)

	d := p.granted(1, "a1 a2")
	p.pause(true)
	if got := giveUp(d); got != connect.CodeFailedPrecondition {
		t.Fatal("gave up during a pause:", got)
	}
	p.pause(false)
	if got := giveUp(d); got != connect.CodeAborted {
		t.Fatal("gave up after a pause:", got)
	}
	p.acked(d, fails)

	d = p.granted(1, "a1 a2")
	if !d.HasFailure() {
		t.Fatal("the grant retries nothing")
	}
	was := epoch
	epoch = "other"
	if got := giveUp(d); got != connect.CodeFailedPrecondition {
		t.Fatal("gave up on an event of another epoch:", got)
	}
	epoch = was
	if got := giveUp(d); got != 0 {
		t.Fatal("giving up:", got)
	}
	var r cellstate.Request
	history := p.entries("request/")
	if err := cellstate.Decode(history[len(history)-1], &r); err != nil {
		t.Fatal(err)
	}
	if r.Kind != cellstate.RequestSkipFailed || r.Name != p.sub || r.Position != p.at[a][0] || r.Actor != "urdr" || r.Error != "broken" {
		t.Fatalf("recorded %+v", r)
	}
	// The worker stops here. Its successor does not handle the event.
	p.pause(true)
	p.pause(false)
	p.acked(d, fails)
	d = p.granted(1, "a1 a2")
	p.skipped(d, 0)
	p.acked(d, v.AckRequest_builder{})
	p.progress(0, 0)
	if left := p.entries("failing/"); len(left) != 0 {
		t.Fatal("the skip outlives its event", left)
	}
}

// checkSkipsAhead skips the event at which a shard waits and then fails on an
// earlier one, of a stream that was parked. The skip has to hold.
func checkSkipsAhead(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "skips-ahead", 2)
	a, b := p.streams[0], p.streams[1]
	skip := func(pos string) {
		t.Helper()
		p.tick()
		if _, err := p.skip(t.Context(), pos); err != nil {
			t.Fatal(err)
		}
	}
	p.add(a, 1)
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	p.add(a, 1)
	p.add(b, 2)
	p.acked(p.granted(1, "b1 b2"), v.AckRequest_builder{Blocked: p.fails(b, 1)})
	skip(p.at[b][0])
	skip(p.at[a][0])

	// A reactor that takes over keeps both skips.
	if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "heir", FromSubscriber: new(p.sub)}.Build()); err != nil {
		t.Fatal(err)
	}
	heir := *p
	heir.sub = "heir"
	d := heir.granted(1, "a1")
	heir.skipped(d, 0)
	heir.acked(d, v.AckRequest_builder{})
	d = heir.granted(1, "a2 b1 b2")
	heir.skipped(d, 1)
	heir.acked(d, v.AckRequest_builder{})
	heir.progress(0, 0)

	// The shard has a turn first, or stream a has.
	d = p.pull(1)
	if p.events(d) == "b1 b2" {
		p.skipped(d, 0)
		p.acked(d, v.AckRequest_builder{Blocked: p.fails(b, 1)}) // A late failure.
		d = p.granted(1, "a1")
	}
	p.skipped(d, 0)
	p.acked(d, v.AckRequest_builder{})
	d = p.granted(0, "a2 b1 b2")
	p.skipped(d, 1)
	p.acked(d, v.AckRequest_builder{Blocked: p.fails(a, 2)})
	d = p.granted(0, "a2 b1 b2")
	if f := d.GetFailure(); f.GetPosition() != p.at[a][1] || !slices.Equal(d.GetSkipped(), []uint32{1}) {
		t.Fatal("the failure of another stream lost the skip:", d)
	}
	// This one is skipped while a worker holds and then fails it.
	skip(p.at[a][1])
	p.acked(d, v.AckRequest_builder{Blocked: p.fails(a, 2)})
	d = p.granted(0, "a2 b1 b2")
	p.skipped(d, 0, 1)
	p.acked(d, v.AckRequest_builder{ThroughPosition: p.at[a][1]})
	if f := p.failure(t.Context(), false); f != nil {
		t.Fatal("a skip is reported as a failure:", f)
	}
	d = p.granted(0, "b1 b2")
	p.skipped(d, 0)
	p.acked(d, v.AckRequest_builder{ThroughPosition: p.at[b][0], Blocked: p.fails(b, 2)})
	d = p.granted(0, "b2")
	if len(d.GetSkipped()) != 0 || d.GetFailure().GetPosition() != p.at[b][1] {
		t.Fatal(d)
	}
	p.acked(d, v.AckRequest_builder{})
	p.progress(0, 0)
	if left := p.entries("failing/"); len(left) != 0 {
		t.Fatal("a skip outlives its event", left)
	}
}

// checkSkipsDeleted deletes the streams of skipped events. No record of the
// skips may stay behind but the requests.
func checkSkipsDeleted(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "skips-gone", 2)
	a, b := p.streams[0], p.streams[1]
	p.add(a, 1)
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	p.add(b, 1)
	p.acked(p.granted(1, "b1"), v.AckRequest_builder{Blocked: p.fails(b, 1)})
	for _, id := range p.streams {
		p.tick()
		if _, err := p.skip(t.Context(), p.at[id][0]); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range p.streams {
		if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id, Reactors: []string{p.sub}, IgnoredSubscribers: []string{p.sub}}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if d := p.pull(1); d != nil {
		t.Fatal("granted a deleted event", p.events(d))
	}
	p.progress(0, 0)
	if left := p.entries("failing/"); len(left) != 0 {
		t.Fatal("a skip outlives its stream", left)
	}
}
