package celltest

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// checkSkipped takes skipped events from the worker that gives up on them to
// the end of an operator's retry.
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
		res, err := c.ReadSkipped(ctx, v.ReadSkippedRequest_builder{Subscriber: p.sub, Position: pos}.Build())
		ok("read", err)
		return res.GetEvent()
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
	claim := func(pos, claim string) (string, error) {
		res, err := c.ClaimRetry(ctx, v.ClaimRetryRequest_builder{Subscriber: p.sub, Position: pos, Claim: claim}.Build())
		return res.GetClaim(), err
	}
	finish := func(pos, claim string, succeeded bool) error {
		_, err := c.FinishRetry(ctx, v.FinishRetryRequest_builder{Subscriber: p.sub, Position: pos, Claim: claim, Succeeded: succeeded}.Build())
		return err
	}
	forget := func(pos string) {
		t.Helper()
		_, err := c.ForgetRetry(ctx, v.ForgetRetryRequest_builder{Subscriber: p.sub, Position: pos}.Build())
		ok("forget", err)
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
	if e := read(pos[0]); e.GetPosition() != pos[0] || e.GetError() != "first" || e.GetRecordedMicros() == 0 || e.GetRetried() {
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
	list(v.ListSkippedRequest_builder{After: after[0].GetPosition(), Shard: new(int32)}, after[1].GetPosition(), after[2].GetPosition())
	list(v.ListSkippedRequest_builder{Retried: true})
	_, err = c.ListSkipped(ctx, v.ListSkippedRequest_builder{Subscriber: p.sub, Shard: new(int32(c.Shards()))}.Build())
	code("an unknown shard", err, connect.CodeInvalidArgument)
	counted(3)

	// One caller at a time retries, and only with its latest claim.
	_, err = claim(pos[3], "")
	code("a retry of another event", err, connect.CodeNotFound)
	for _, made := range []string{"0", "1", "x"} {
		for _, at := range []string{pos[0], pos[3]} {
			_, err = claim(at, made)
			code("renewing a claim that nobody has", err, connect.CodeAborted)
		}
	}
	first, err := claim(pos[0], "")
	if err != nil || first == "" {
		t.Fatal("claim", first, err)
	}
	if other, err := claim(pos[0], ""); err != nil || other != "" {
		t.Fatal("claimed twice", other, err)
	}
	renewed, err := claim(pos[0], first)
	if err != nil || renewed == "" {
		t.Fatal("renewed", renewed, err)
	}
	code("finishing without a claim", finish(pos[0], "", false), connect.CodeAborted)
	ok("failed retry", finish(pos[0], renewed, false))
	ok("the same again", finish(pos[0], renewed, false))
	code("another result", finish(pos[0], renewed, true), connect.CodeAborted)
	code("finishing without a claim", finish(pos[0], "", false), connect.CodeAborted)
	_, err = claim(pos[0], renewed)
	code("renewing a finished claim", err, connect.CodeAborted)
	counted(3)
	again, err := claim(pos[0], "")
	if err != nil || again == "" {
		t.Fatal("claim after a failed retry", again, err)
	}
	_, err = claim(pos[0], renewed)
	code("renewing an old claim", err, connect.CodeAborted)
	code("finishing with an old claim", finish(pos[0], renewed, false), connect.CodeAborted)
	ok("retry", finish(pos[0], again, true))
	_, err = claim(pos[0], "")
	code("a second retry", err, connect.CodeNotFound)
	counted(2)
	list(v.ListSkippedRequest_builder{}, pos[1], pos[2])
	list(v.ListSkippedRequest_builder{Retried: true, Shard: new(int32)}, pos[0])

	// The retried event stays until the grant has passed it.
	forget(pos[0])
	if !read(pos[0]).GetRetried() {
		t.Fatal("forgotten before the acknowledgement")
	}
	p.acked(d, v.AckRequest_builder{ThroughPosition: pos[1]})
	forget(pos[0])
	forget(pos[1])
	if read(pos[0]) != nil || read(pos[1]) == nil {
		t.Fatal("left", read(pos[0]), read(pos[1]))
	}
	d = p.granted(1, "a3 a4")
	if !slices.Equal(d.GetSkipped(), []uint32{0}) {
		t.Fatal("skipped", d.GetSkipped())
	}
	p.acked(d, v.AckRequest_builder{})
	list(v.ListSkippedRequest_builder{}, pos[1], pos[2])
}
