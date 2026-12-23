package celltest

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// checkSkipped takes skipped events from the worker that gives up on them until
// the subscriber has passed them. They stay listed.
func checkSkipped(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	p := newParker(t, c, "skips", 1)
	id := p.streams[0]
	p.add(id, 4)
	pos := p.tokens[id]
	code := func(what string, err error, want connect.Code) {
		t.Helper()
		if connect.CodeOf(err) != want {
			t.Fatalf("%s: %v, want %v", what, err, want)
		}
	}
	ok := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(what, err)
		}
	}
	skip := func(r v.SkipEventRequest_builder) error {
		r.Subscriber = p.sub
		_, err := c.SkipEvent(ctx, r.Build())
		return err
	}
	read := func(pos string) *v.DeliverySkip {
		t.Helper()
		page, err := c.ListSkipped(ctx, v.ListSkippedRequest_builder{Subscriber: p.sub}.Build())
		ok("read", err)
		for _, e := range page.GetEvents() {
			if e.GetPosition() == pos {
				return e
			}
		}
		return nil
	}
	list := func(r v.ListSkippedRequest_builder, want ...string) {
		t.Helper()
		r.Subscriber, r.Limit = p.sub, 1
		var got []string
		for {
			page, err := c.ListSkipped(ctx, r.Build())
			ok("list", err)
			for _, e := range page.GetEvents() {
				got = append(got, e.GetPosition())
			}
			if r.After = page.GetNext(); r.After == "" {
				break
			}
		}
		slices.Sort(got)
		if want = slices.Sorted(slices.Values(want)); !slices.Equal(got, want) {
			t.Fatalf("listed %v, want %v", got, want)
		}
	}
	counted := func(want int) {
		t.Helper()
		ps, err := c.SubscriberProgress(ctx, []string{p.sub})
		if err != nil || len(ps) != 1 || ps[0].Skipped != want {
			t.Fatalf("progress %+v, %v; want %d skipped", ps, err, want)
		}
	}

	d := p.granted(1, "a1 a2 a3 a4")
	generation := d.GetGeneration()
	ok("skip", skip(v.SkipEventRequest_builder{Position: pos[0], Error: "first"}))
	ok("skip again", skip(v.SkipEventRequest_builder{Position: pos[0], Error: "second"}))
	if e := read(pos[0]); e.GetPosition() != pos[0] || e.GetError() != "first" || e.GetRecordedMicros() == 0 {
		t.Fatal("recorded", e)
	}
	ok("give up", skip(v.SkipEventRequest_builder{Position: pos[1], Generation: &generation, Actor: "urdr"}))
	if e := read(pos[2]); e != nil {
		t.Fatal("skipped by nobody", e)
	}
	code("a foreign position", skip(v.SkipEventRequest_builder{Position: "nowhere"}), connect.CodeInvalidArgument)
	code("another version", skip(v.SkipEventRequest_builder{Position: pos[2], HandlerVersion: 1}), connect.CodeFailedPrecondition)

	code("a version out of range", skip(v.SkipEventRequest_builder{Position: pos[2], HandlerVersion: 1 << 63}), connect.CodeInvalidArgument)

	// A pause ends the right to give up, but not a handler's own skip.
	pause := func(paused bool) {
		t.Helper()
		_, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: p.sub, Paused: paused}.Build())
		ok("pause", err)
	}
	pause(true)
	code("giving up during a pause", skip(v.SkipEventRequest_builder{Position: pos[2], Generation: &generation, Actor: "urdr"}), connect.CodeAborted)
	ok("giving up on a skipped event", skip(v.SkipEventRequest_builder{Position: pos[1], Generation: &generation, Actor: "urdr"}))
	ok("skip during a pause", skip(v.SkipEventRequest_builder{Position: pos[2]}))
	pause(false)
	code("giving up after a handover", skip(v.SkipEventRequest_builder{Position: pos[3], HandlerVersion: 1, Generation: &generation, Actor: "urdr"}), connect.CodeAborted)
	code("giving up after a pause", skip(v.SkipEventRequest_builder{Position: pos[3], Generation: &generation, Actor: "urdr"}), connect.CodeAborted)

	list(v.ListSkippedRequest_builder{}, pos[0], pos[1], pos[2])
	// The order is stable, but not that of the events.
	page, err := c.ListSkipped(ctx, v.ListSkippedRequest_builder{Subscriber: p.sub}.Build())
	ok("list", err)
	after := page.GetEvents()
	list(v.ListSkippedRequest_builder{After: after[0].GetPosition()}, after[1].GetPosition(), after[2].GetPosition())
	counted(3)

	p.acked(d, v.AckRequest_builder{ThroughPosition: pos[1]})
	d = p.granted(1, "a3 a4")
	if !slices.Equal(d.GetSkipped(), []uint32{0}) {
		t.Fatal("skipped", d.GetSkipped())
	}
	p.acked(d, v.AckRequest_builder{})
	list(v.ListSkippedRequest_builder{}, pos[0], pos[1], pos[2])
	counted(3)
}
