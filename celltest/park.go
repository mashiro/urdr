package celltest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// parker drives one subscriber on the streams of a single shard.
type parker struct {
	urdr.Cell
	t       *testing.T
	sub     string
	streams []string
	heads   map[string]uint64
	// By stream and then version, the token and the position of each event.
	tokens, at map[string][]string
}

func newParker(t *testing.T, c urdr.Cell, sub string, streams int) *parker {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	p := &parker{Cell: c, t: t, sub: sub, heads: map[string]uint64{}, tokens: map[string][]string{}, at: map[string][]string{}}
	for i := 0; len(p.streams) < streams; i++ {
		id := fmt.Sprint(sub, "/", i)
		if store.Shard(store.StreamRef{Type: "cart", ID: id}, c.Shards()) == 0 {
			p.streams = append(p.streams, id)
		}
	}
	// The subscriber reads its own streams only.
	if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: sub, FromNow: new(true)}.Build()); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *parker) add(id string, events int) {
	p.t.Helper()
	for range events {
		token, err := p.commit(p.t.Context(), id)
		if err != nil {
			p.t.Fatal(err)
		}
		p.tokens[id] = append(p.tokens[id], token)
		p.at[id] = append(p.at[id], tokens.End(p.t, token))
	}
}

// commit appends an event without keeping its position. One goroutine at a time
// may call it for a stream.
func (p *parker) commit(ctx context.Context, id string) (string, error) {
	out, err := p.CommitDecision(ctx, v.CommitDecisionRequest_builder{
		StreamType: "cart", StreamId: id, Command: "add", CommandId: fmt.Sprint(p.sub, p.heads[id]+1), ExpectedVersion: p.heads[id],
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()},
	}.Build())
	if err != nil {
		return "", err
	}
	p.heads[id]++
	return out.GetToken(), nil
}

// laterEvent is an event that a worker of a former release does not know. The one of pull
// and granted knows it.
const laterEvent = "cart/7"

// pull returns nil without a grant.
func (p *parker) pull(maxParked uint32) *v.PullDeliveryResponse {
	p.t.Helper()
	d, err := p.PullDelivery(p.t.Context(), v.PullDeliveryRequest_builder{Subscriber: p.sub, MaxParked: maxParked, Knows: []string{laterEvent}}.Build())
	if err != nil {
		p.t.Fatal(err)
	}
	if d.GetGrant().GetGrantId() == "" {
		return nil
	}
	return d
}

// granted waits for a retry to be due.
func (p *parker) granted(maxParked uint32, want string) *v.PullDeliveryResponse {
	p.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if d := p.pull(maxParked); d != nil {
			if got := p.events(d); got != want {
				p.t.Fatalf("granted %s, want %s", got, want)
			}
			return d
		}
	}
	p.t.Fatalf("no grant, want %s", want)
	return nil
}

// failureOf returns the one failure that a grant retries, or nil.
func failureOf(d *v.PullDeliveryResponse) *v.DeliveryFailure {
	if len(d.GetFailures()) != 1 {
		return nil
	}
	return d.GetFailures()[0]
}

func (p *parker) events(d *v.PullDeliveryResponse) string {
	var out []string
	for _, rec := range d.GetGrant().GetRecords() {
		out = append(out, fmt.Sprintf("%c%d", 'a'+slices.Index(p.streams, rec.GetStreamId()), rec.GetVersion()))
	}
	return strings.Join(out, " ")
}

func (p *parker) ack(d *v.PullDeliveryResponse, r v.AckRequest_builder) error {
	r.Subscriber, r.GrantId = p.sub, d.GetGrant().GetGrantId()
	if r.MaxBackoffMillis == 0 {
		r.MaxBackoffMillis = 1
	}
	_, err := p.Ack(p.t.Context(), r.Build())
	return err
}

func (p *parker) acked(d *v.PullDeliveryResponse, r v.AckRequest_builder) {
	p.t.Helper()
	if err := p.ack(d, r); err != nil {
		p.t.Fatal(err)
	}
}

func (p *parker) fails(id string, version int) *v.ParkedEvent {
	return v.ParkedEvent_builder{Position: p.at[id][version-1], Error: "broken"}.Build()
}

// eventually sends r again for a while when the Cell is unavailable, as a
// database under load can be. Only for requests that are safe to repeat. The
// limit is longer than a try may take, but shorter than the lease of a grant.
func eventually[Req, Res any](ctx context.Context, call func(context.Context, Req) (Res, error), r Req) (Res, error) {
	start := time.Now()
	for tries := 1; ; tries++ {
		res, err := call(ctx, r)
		if err == nil {
			return res, nil
		}
		if connect.CodeOf(err) != connect.CodeUnavailable || time.Since(start) > 8*time.Second {
			// The message of a connect error leaves its cause out.
			return res, fmt.Errorf("%w (cause: %v, tries: %d, after %v)", err, errors.Unwrap(err), tries, time.Since(start))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (p *parker) passed(id string, version int) bool {
	p.t.Helper()
	res, err := eventually(p.t.Context(), p.Passed, v.PassedRequest_builder{Subscriber: p.sub, Token: p.tokens[id][version-1]}.Build())
	if err != nil {
		p.t.Fatal(err)
	}
	event, err := eventually(p.t.Context(), p.PassedEvent, v.PassedEventRequest_builder{Subscriber: p.sub, Position: p.at[id][version-1]}.Build())
	if err != nil {
		p.t.Fatal(err)
	}
	return res.GetStatus() == passed && event.GetPassed()
}

// progress expects the parked streams, and the events behind of the shard.
func (p *parker) progress(parked int, behind uint64) {
	p.t.Helper()
	ps, err := p.SubscriberProgress(p.t.Context(), []string{p.sub})
	if err != nil || len(ps) != 1 || ps[0].Parked != parked || ps[0].Behind != behind || (ps[0].Lag > 0) != (behind > 0) {
		p.t.Fatalf("progress = %+v, %v; want %d parked and %d behind", ps, err, parked, behind)
	}
}

func (p *parker) listed(name string) []*v.DeliveryFailure {
	p.t.Helper()
	var out []*v.DeliveryFailure
	after := ""
	for {
		page, err := p.ListParked(p.t.Context(), v.ListParkedRequest_builder{Subscriber: name, After: after, Limit: 1}.Build())
		if err != nil {
			p.t.Fatal(err)
		}
		out = append(out, page.GetStreams()...)
		if after = page.GetNext(); after == "" {
			return out
		}
	}
}

// failure returns what the status shows, or nil.
func (p *parker) failure(ctx context.Context, shardsOnly bool) *v.DeliveryFailure {
	p.t.Helper()
	res, err := p.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: p.sub, ShardsOnly: shardsOnly}.Build())
	if err != nil {
		p.t.Fatal(err)
	}
	return res.GetFailure()
}

// skip gives up on the event at pos and returns its position.
func (p *parker) skip(ctx context.Context, pos string) (string, error) {
	res, err := p.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: p.sub, Position: pos, Actor: "operator"}.Build())
	return res.GetPosition(), err
}

func (p *parker) pause(paused bool) {
	p.t.Helper()
	p.tick()
	if _, err := p.PauseSubscriber(p.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: p.sub, Paused: paused}.Build()); err != nil {
		p.t.Fatal(err)
	}
}

// tick moves a fake clock, which gives an operator's request its identity.
func (p *parker) tick() { time.Sleep(10 * time.Microsecond) }

// checkParkUnreadStep fails an event because the release cannot read a recorded
// step. These failures wait longer and longer like others, but end no retries,
// and only the ones after them count for giving up.
func checkParkUnreadStep(t *testing.T, c urdr.Cell) {
	t.Helper()
	p := newParker(t, c, "unread", 1)
	a := p.streams[0]
	p.add(a, 1)
	unread := p.fails(a, 1)
	unread.SetUnreadStep(true)
	d := p.granted(1, "a1")
	since := int64(0)
	for i, step := range []struct {
		event   *v.ParkedEvent
		counted bool
	}{{p.fails(a, 1), true}, {unread, false}, {unread, false}, {unread, false}, {p.fails(a, 1), true}} {
		p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{step.event}, MaxRetries: new(uint32(1)), MaxBackoffMillis: 1})
		d = p.granted(1, "a1")
		f := failureOf(d)
		if i == 0 {
			since = f.GetSinceMicros()
		}
		counted := f.GetCountedMicros()
		if f.GetFailures() != uint32(i+1) || f.GetSinceMicros() != since || (counted != 0) != step.counted || i == 0 && counted != since || i > 0 && counted != 0 && counted <= since {
			t.Fatalf("after failure %d: %v", i+1, f)
		}
	}
	counted := failureOf(d).GetCountedMicros()
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(1)), MaxBackoffMillis: 1})
	if got := p.listed(p.sub); len(got) != 1 || got[0].GetRetryMicros() != 0 || got[0].GetCountedMicros() != counted {
		t.Fatalf("the retries of the event itself do not end: %v", got)
	}
}

func checkPark(t *testing.T, c urdr.Cell) {
	t.Helper()
	p := newParker(t, c, "park", 3)
	a, b, last := p.streams[0], p.streams[1], p.streams[2]
	p.add(a, 2)
	p.add(b, 1)
	p.add(a, 1)
	d := p.granted(1, "a1 a2 b1 a3")
	if d.GetParkRoom() != 1 {
		t.Fatal("room", d.GetParkRoom())
	}
	if err := p.ack(d, v.AckRequest_builder{ThroughPosition: p.at[a][1], Park: []*v.ParkedEvent{p.fails(b, 1)}}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("parked an event beyond the acknowledged part:", err)
	}
	// Stream a waits from its second event, without a retry until the resume
	// below. The checkpoint passes all four.
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 2)}, MaxRetries: new(uint32(0))})
	if d := p.pull(1); d != nil {
		t.Fatal("granted a held event:", p.events(d))
	}
	if !p.passed(a, 1) || p.passed(a, 2) || p.passed(a, 3) || !p.passed(b, 1) {
		t.Fatal("a wait for a held event passed, or one for another event did not")
	}
	p.progress(1, 2)
	// A new event of a held stream moves the checkpoint without a grant.
	p.add(a, 1)
	p.add(b, 1)
	d = p.pull(1)
	if d == nil || p.events(d) != "b2" || d.GetParkRoom() != 0 {
		t.Fatal("the shard did not go on:", d)
	}
	// Without room the shard waits before the event.
	p.acked(d, v.AckRequest_builder{Blocked: p.fails(b, 2)})
	p.progress(1, 4)
	d = p.granted(1, "b2")
	if f := failureOf(d); f.GetPosition() != p.at[b][1] || f.GetStreamType() != "cart" || f.GetStreamId() != b || f.GetVersion() != 2 || f.GetFailures() != 1 || f.GetError() != "broken" {
		t.Fatal(f)
	}
	if f := p.failure(t.Context(), true); !proto.Equal(f, failureOf(d)) {
		t.Fatal("the status shows another failure:", f)
	}
	p.acked(d, v.AckRequest_builder{})
	p.progress(1, 3)

	// The retry fails twice on the same event, then twice on the next one.
	p.pause(true)
	p.pause(false)
	d = p.granted(1, "a2 a3 a4")
	if d.GetParkRoom() != 1 {
		t.Fatal("room for its own stream", d.GetParkRoom())
	}
	if err := p.ack(d, v.AckRequest_builder{Blocked: p.fails(a, 2)}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("a retry blocked the shard:", err)
	}
	failed := time.Now()
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 2)}, MaxBackoffMillis: 200})
	d = p.granted(1, "a2 a3 a4")
	if waited := time.Since(failed); waited < 100*time.Millisecond {
		t.Fatal("retried before the backoff, after", waited)
	}
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}, MaxRetries: new(uint32(1))})
	if !p.passed(a, 2) || p.passed(a, 3) {
		t.Fatal("the retry did not move on")
	}
	d = p.granted(1, "a3 a4")
	f := failureOf(d)
	if f.GetPosition() != p.at[a][2] || f.GetFailures() != 1 || f.GetRetryMicros() < f.GetUpdatedMicros() {
		t.Fatal(f)
	}
	if got := p.failure(t.Context(), true); got != nil {
		t.Fatal("a parked stream stops the shard:", got)
	}
	since := f.GetSinceMicros()
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}, MaxRetries: new(uint32(1))})
	time.Sleep(20 * time.Millisecond)
	if d := p.pull(1); d != nil {
		t.Fatal("retried without retries left", p.events(d))
	}
	if got := p.listed(p.sub); len(got) != 1 || got[0].GetStreamId() != a || got[0].GetVersion() != 3 || got[0].GetFailures() != 2 || got[0].GetRetryMicros() != 0 || got[0].GetSinceMicros() != since || !proto.Equal(got[0], p.failure(t.Context(), false)) {
		t.Fatalf("listed %v", got)
	}

	// Another subscriber can take over its unread events.
	if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "copy", FromSubscriber: new(p.sub)}.Build()); err != nil {
		t.Fatal(err)
	}
	other := *p
	other.sub = "copy"
	d = other.granted(1, "a3 a4")
	other.acked(d, v.AckRequest_builder{ThroughPosition: p.at[a][2]})
	other.acked(other.granted(1, "a4"), v.AckRequest_builder{})
	other.progress(0, 0)

	// Resuming a paused subscriber retries the stopped streams. A failure
	// during the pause does not count.
	p.pause(true)
	if got := p.listed(p.sub); len(got) != 1 || got[0].GetRetryMicros() != 0 || got[0].GetError() != "broken" {
		t.Fatalf("listed during a pause %v", got)
	}
	p.pause(false)
	if got := p.listed(p.sub); len(got) != 1 || got[0].GetRetryMicros() == 0 || got[0].GetError() != "broken" {
		t.Fatalf("listed after a resume %v", got)
	}
	d = p.granted(1, "a3 a4")
	p.pause(true)
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}, MaxRetries: new(uint32(0))})
	if d := p.pull(1); d != nil {
		t.Fatal("grant while paused")
	}
	if f := p.failure(t.Context(), false); f != nil {
		t.Fatal("a failure is active while paused:", f)
	}
	if _, err := p.skip(t.Context(), ""); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("skipped while paused:", err)
	}
	p.pause(false)
	d = p.granted(1, "a3 a4")
	// So does a new handler version, which also revokes the grant.
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}, MaxRetries: new(uint32(0))})
	for _, version := range []uint64{1, 0} {
		if _, err := c.SetHandlerVersion(t.Context(), v.SetHandlerVersionRequest_builder{Subscriber: p.sub, HandlerVersion: version}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	d = p.granted(1, "a3 a4")
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}, MaxRetries: new(uint32(0))})

	// Skipping the failed event goes on after it, also when a retry is out.
	if pos, err := p.skip(t.Context(), ""); err != nil || pos != p.at[a][2] {
		t.Fatal(pos, err)
	}
	if f := p.failure(t.Context(), false); f != nil {
		t.Fatal("a skipped failure is still reported:", f)
	}
	if _, err := p.skip(t.Context(), ""); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("skipped twice:", err)
	}
	d = p.granted(1, "a3 a4")
	if !slices.Equal(d.GetSkipped(), []uint32{0}) || (len(d.GetFailures()) > 0) {
		t.Fatal(d)
	}
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 4)}})
	d = p.granted(1, "a4")
	if _, err := p.skip(t.Context(), p.at[a][3]); err != nil {
		t.Fatal(err)
	}
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 4)}, MaxRetries: new(uint32(0))})
	d = p.granted(1, "a4")
	if len(d.GetSkipped()) != 1 {
		t.Fatal("a late failure hid the skip")
	}
	p.acked(d, v.AckRequest_builder{})
	p.progress(0, 0)

	// The shard and its parked streams take turns.
	p.add(a, 1)
	p.acked(p.granted(1, "a5"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 5)}})
	time.Sleep(20 * time.Millisecond)
	p.add(last, 1)
	first := p.pull(1)
	p.acked(first, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 5)}})
	time.Sleep(20 * time.Millisecond)
	second := p.pull(1)
	if p.events(first) != "a5" || p.events(second) != "c1" {
		t.Fatalf("granted %s, then %s", p.events(first), p.events(second))
	}
	p.acked(second, v.AckRequest_builder{})
	p.acked(p.granted(1, "a5"), v.AckRequest_builder{})
	p.progress(0, 0)
}

// checkParkDeleted deletes streams that a subscriber holds, retries or waits at.
func checkParkDeleted(t *testing.T, c urdr.Cell) {
	t.Helper()
	p := newParker(t, c, "gone", 3)
	remove := func(id string, ignored ...string) error {
		_, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id, Reactors: []string{p.sub}, IgnoredSubscribers: ignored}.Build())
		return err
	}
	a, b, last := p.streams[0], p.streams[1], p.streams[2]
	for _, id := range []string{b, a, last} {
		p.add(id, 1)
	}
	// Stream b has no retries, so that a is the one due.
	p.acked(p.granted(2, "b1 a1 c1"), v.AckRequest_builder{ThroughPosition: p.at[b][0], Park: []*v.ParkedEvent{p.fails(b, 1)}, MaxRetries: new(uint32(0))})
	p.acked(p.granted(2, "a1 c1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
	if err := remove(a); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("deleted a held event:", err)
	}
	p.progress(2, 2)
	d := p.granted(2, "a1")
	if err := remove(a, p.sub); err != nil {
		t.Fatal(err)
	}
	p.progress(1, 1)
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
	p.progress(1, 1)
	if err := remove(b, p.sub); err != nil {
		t.Fatal(err)
	}
	if got := p.listed(p.sub); len(got) != 0 {
		t.Fatalf("listed %+v", got)
	}
	time.Sleep(20 * time.Millisecond)
	if d := p.pull(2); d != nil {
		t.Fatal("granted a deleted stream")
	}
	p.progress(0, 0)

	// The event at which the shard waits.
	p.add(last, 1)
	d = p.granted(0, "c2")
	if err := remove(last, p.sub); err != nil {
		t.Fatal(err)
	}
	p.acked(d, v.AckRequest_builder{Blocked: p.fails(last, 2)})
	if d := p.pull(0); d != nil {
		t.Fatal("granted a deleted event")
	}
	p.progress(0, 0)
}

// checkParkMany holds more events than one grant takes.
func checkParkMany(t *testing.T, c urdr.Cell) {
	t.Helper()
	p := newParker(t, c, "many", 2)
	a, b := p.streams[0], p.streams[1]
	p.add(a, 1)
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	p.add(a, 299)
	p.add(b, 1)
	d := p.pull(1)
	for ; d == nil; d = p.pull(1) { // Pages of held events come back empty.
	}
	if p.events(d) != "b1" {
		t.Fatal(p.events(d))
	}
	p.acked(d, v.AckRequest_builder{})
	p.progress(1, 300)
	p.pause(true)
	p.pause(false)
	next := uint64(1)
	for next <= 300 {
		d := p.pull(1)
		if d == nil {
			time.Sleep(time.Millisecond)
			continue
		}
		for _, rec := range d.GetGrant().GetRecords() {
			if rec.GetStreamId() != a || rec.GetVersion() != next {
				t.Fatalf("got %s version %d, want %d", rec.GetStreamId(), rec.GetVersion(), next)
			}
			next++
		}
		if p.passed(a, int(next-1)) {
			t.Fatal("passed before the acknowledgement")
		}
		p.acked(d, v.AckRequest_builder{})
	}
	p.progress(0, 0)
}

// checkParkStreams parks more streams than a status reads one by one, and than one grant
// takes. One of them is deleted.
func checkParkStreams(t *testing.T, c urdr.Cell) {
	t.Helper()
	const streams = 1100
	ctx := t.Context()
	p := newParker(t, c, "streams", streams)
	commits := make(chan string)
	errs := make(chan error, 16)
	for range cap(errs) {
		go func() {
			var first error
			for id := range commits {
				if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{
					StreamType: "cart", StreamId: id, Command: "add", CommandId: "one",
					Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()},
				}.Build()); err != nil && first == nil {
					first = err
				}
			}
			errs <- first
		}()
	}
	for _, id := range p.streams {
		commits <- id
	}
	close(commits)
	for range cap(errs) {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	// handled takes grants until each of n streams was in one.
	handled := func(n int, ack func([]*v.ClusterRecord) v.AckRequest_builder) (grants int) {
		t.Helper()
		seen := map[string]bool{}
		for deadline := time.Now().Add(20 * time.Second); len(seen) < n; {
			d := p.pull(streams)
			if d == nil {
				if time.Now().After(deadline) {
					t.Fatalf("got %d of %d streams", len(seen), n)
				}
				time.Sleep(time.Millisecond)
				continue
			}
			for _, rec := range d.GetGrant().GetRecords() {
				if seen[rec.GetStreamId()] {
					t.Fatal("granted again:", rec.GetStreamId())
				}
				seen[rec.GetStreamId()] = true
			}
			p.acked(d, ack(d.GetGrant().GetRecords()))
			grants++
		}
		return grants
	}
	handled(streams, func(records []*v.ClusterRecord) v.AckRequest_builder {
		r := v.AckRequest_builder{MaxRetries: new(uint32(0))}
		for _, rec := range records {
			r.Park = append(r.Park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "broken"}.Build())
		}
		return r
	})
	p.progress(streams, streams)
	if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: p.streams[streams/2], IgnoredSubscribers: []string{p.sub}}.Build()); err != nil {
		t.Fatal(err)
	}
	p.progress(streams-1, streams-1)
	p.pause(true)
	p.pause(false)
	if grants := handled(streams-1, func([]*v.ClusterRecord) v.AckRequest_builder { return v.AckRequest_builder{} }); grants > streams/cellstate.MaxRetries+1 {
		t.Errorf("%d grants for %d streams that are due together", grants, streams-1)
	}
	p.progress(0, 0)
}

// CheckParkedApart retries one parked stream and goes on with new events while the
// failure of another one, which waits, cannot be read. A Cell that reads it for every
// delivery gets slower with each stream that waits. spoil damages the entry.
func CheckParkedApart(t *testing.T, c urdr.Cell, spoil func(key string)) {
	t.Helper()
	p := newParker(t, c, "apart", 3)
	a, b, other := p.streams[0], p.streams[1], p.streams[2]
	p.add(other, 1)
	p.acked(p.granted(3, "c1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(other, 1)}, MaxRetries: new(uint32(0))})
	spoil(cellstate.ParkedKey(p.sub, store.StreamRef{Type: "cart", ID: other}))
	p.add(a, 1)
	p.acked(p.granted(3, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
	p.acked(p.granted(3, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	p.add(b, 1)
	p.acked(p.granted(3, "b1"), v.AckRequest_builder{})
	if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: a, IgnoredSubscribers: []string{p.sub}}.Build()); err != nil {
		t.Fatal(err)
	}
	p.add(b, 1)
	p.acked(p.granted(3, "b2"), v.AckRequest_builder{})
	// The damage does not keep the stream itself.
	if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: other, IgnoredSubscribers: []string{p.sub}}.Build()); err != nil {
		t.Fatal(err)
	}
	p.progress(0, 0)
	p.pause(true)
	p.pause(false)
	p.add(b, 1)
	p.acked(p.granted(3, "b3"), v.AckRequest_builder{})
}

// checkParkGone deletes the stream through which a worker acknowledges a grant of several
// streams. The ones before it are done.
func checkParkGone(t *testing.T, c urdr.Cell) {
	t.Helper()
	p := newParker(t, c, "gone", 2)
	a, b := p.streams[0], p.streams[1]
	p.add(a, 1)
	p.add(b, 2)
	p.acked(p.granted(2, "a1 b1 b2"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1), p.fails(b, 1)}, MaxRetries: new(uint32(0))})
	p.pause(true)
	p.pause(false)
	d := p.granted(2, "a1 b1 b2")
	if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: b, IgnoredSubscribers: []string{p.sub}}.Build()); err != nil {
		t.Fatal(err)
	}
	p.acked(d, v.AckRequest_builder{ThroughPosition: p.at[b][0]})
	p.progress(0, 0)
}

// CheckRandomParking runs workers that fail, stop halfway and answer late while
// operators skip and pause. No event may be lost, hidden from a wait or handled
// before an earlier one of its stream. With crashes, workers also vanish or
// answer after their lease, which needs a test with a fake clock. Without them,
// a worker that answers late renews its grant. That works on a slow Cell too, as
// long as each question takes less than the lease and the worker answers within
// the 5 minutes for which a grant can be renewed.
func CheckRandomParking(t *testing.T, c urdr.Cell, seed uint64, crashes bool) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 7))
	ctx := t.Context()
	p := newParker(t, c, fmt.Sprint("random", seed), 4)
	room := uint32(seed % 4)
	done := map[string]uint64{} // The last version in effect per stream.
	var trace []string
	note := func(format string, args ...any) { trace = append(trace, fmt.Sprintf(format, args...)) }
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("seed %d: %s\n%s", seed, fmt.Sprintf(format, args...), strings.Join(trace, "\n"))
	}
	skipped := map[string]bool{}
	// Workers can differ in how many streams they may park, as in a rollout.
	pull := func() *v.PullDeliveryResponse {
		d := p.pull(uint32(rng.IntN(int(room) + 1)))
		for i, rec := range d.GetGrant().GetRecords() {
			if skipped[rec.GetPosition()] && !slices.Contains(d.GetSkipped(), uint32(i)) {
				fail("the skip of %s version %d is lost", rec.GetStreamId(), rec.GetVersion())
			}
		}
		return d
	}
	work := func(d *v.PullDeliveryResponse, failing int, crash bool) {
		var req v.AckRequest_builder
		if seed%3 == 0 {
			req.MaxRetries = new(uint32(rng.IntN(3)))
		}
		recs := d.GetGrant().GetRecords()
		cut := len(recs)
		if rng.IntN(3) == 0 {
			cut = 1 + rng.IntN(len(recs))
		}
		failed := map[string]bool{}
		for i, rec := range recs {
			id := rec.GetStreamId()
			if i >= cut {
				break
			}
			switch {
			case failed[id]:
			case slices.Contains(d.GetSkipped(), uint32(i)):
				if rec.GetVersion() > done[id] {
					fail("%s version %d is skipped, but nobody skipped it", id, rec.GetVersion())
				}
			case rng.IntN(100) < failing:
				event := v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "e"}.Build()
				if len(req.Park) >= int(d.GetParkRoom()) {
					req.Blocked = event
				} else {
					failed[id] = true
					req.Park = append(req.Park, event)
				}
			default:
				if rec.GetVersion() > done[id]+1 {
					fail("stream %s ran version %d after %d", id, rec.GetVersion(), done[id])
				}
				done[id] = max(done[id], rec.GetVersion())
			}
			if req.Blocked != nil {
				cut = i
				break
			}
			req.ThroughPosition = rec.GetPosition()
		}
		if cut == len(recs) {
			req.ThroughPosition = ""
		}
		note("work %s through %d parks %d blocked %v crash %v", p.events(d), cut, len(req.Park), req.Blocked != nil, crash)
		if crash {
			return
		}
		if err := p.ack(d, req); err != nil && (!crashes || connect.CodeOf(err) != connect.CodeAborted) {
			fail("ack: %v", err)
		}
	}
	type held struct {
		*v.PullDeliveryResponse
		renewed time.Time
	}
	var late []held
	// The questions below can take longer than a lease.
	renew := func() {
		for i, d := range late {
			if crashes || time.Since(d.renewed) < 2*time.Second {
				continue
			}
			late[i].renewed = time.Now()
			if _, err := eventually(ctx, p.RenewGrant, v.RenewGrantRequest_builder{Subscriber: p.sub, GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
				fail("renew: %v", err)
			}
		}
	}
	check := func() {
		for id, tokens := range p.tokens {
			for i := range tokens {
				renew()
				if p.passed(id, i+1) && uint64(i+1) > done[id] {
					fail("a wait for %s version %d passed, but only %d ran", id, i+1, done[id])
				}
			}
		}
	}
	paused := false
	for range 60 {
		switch n := rng.IntN(12); {
		case n < 3:
			id, events := p.streams[rng.IntN(len(p.streams))], 1+rng.IntN(3)
			p.add(id, events)
			note("append %d to %s", events, id)
		case n < 8:
			at := time.Now()
			if d := pull(); d != nil {
				if rng.IntN(5) == 0 {
					late = append(late, held{d, at})
				} else {
					work(d, 30, crashes && rng.IntN(6) == 0)
				}
			}
		case n == 8 && len(late) > 0:
			work(late[0].PullDeliveryResponse, 30, false)
			late = late[1:]
		case n == 9:
			f := p.failure(ctx, false)
			if f == nil {
				break
			}
			// The handler may have succeeded in a grant that is still out.
			p.tick()
			if _, err := p.skip(ctx, f.GetPosition()); err != nil {
				fail("skip: %v", err)
			}
			skipped[f.GetPosition()] = true
			done[f.GetStreamId()] = max(done[f.GetStreamId()], f.GetVersion())
			note("skip %s version %d", f.GetStreamId(), f.GetVersion())
		case n == 10:
			paused = !paused
			p.pause(paused)
			note("paused %v", paused)
		case crashes:
			time.Sleep(time.Duration(rng.IntN(15000)) * time.Millisecond)
		default:
			time.Sleep(2 * time.Millisecond)
		}
		check()
	}
	for ; len(late) > 0; late = late[1:] {
		renew()
		work(late[0].PullDeliveryResponse, 0, false)
	}
	if !paused {
		p.pause(true)
	}
	p.pause(false) // This retries what stopped.
	step := 2 * time.Millisecond
	if crashes {
		step = 11 * time.Second
	}
	for idle := 0; idle < 5; idle++ {
		time.Sleep(step)
		for d := pull(); d != nil; d = pull() {
			work(d, 0, false)
			idle = 0
		}
	}
	check()
	for id, tokens := range p.tokens {
		if done[id] != uint64(len(tokens)) || !p.passed(id, len(tokens)) {
			fail("stream %s ended at %d of %d", id, done[id], len(tokens))
		}
	}
	p.progress(0, 0)
	if got := p.listed(p.sub); len(got) != 0 {
		fail("%d streams stay parked", len(got))
	}
	if left := p.failure(context.WithoutCancel(ctx), false); left != nil {
		fail("a failure stays: %v", left)
	}
}

// checkParkedPair waits for a command on two streams of one shard while the
// first of them is parked.
func checkParkedPair(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "park-pair", 2)
	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	var ds []*v.CommitDecisionRequest
	for _, id := range p.streams {
		ds = append(ds, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: "park-pair", Events: []*v.DecidedEvent{ev}}.Build())
	}
	out, err := p.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: ds}.Build())
	if err != nil {
		t.Fatal(err)
	}
	d := p.granted(16, "a1 b1")
	failed := v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[0].GetPosition(), Error: "broken"}.Build()
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{failed}})
	wantPassed(t, p, p.sub, out.GetToken(), waiting)
	p.acked(p.granted(16, "a1"), v.AckRequest_builder{})
	wantPassed(t, p, p.sub, out.GetToken(), passed)
}

// checkParkSkipped skips an event while a grant still holds it.
func checkParkSkipped(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "park-skipped", 1)
	a := p.streams[0]
	once := v.AckRequest_builder{MaxRetries: new(uint32(0))}
	skip := func(pos string) {
		t.Helper()
		p.tick()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := p.skip(ctx, pos); err != nil {
			t.Fatal(err)
		}
	}

	// The shard waits at an event that a later grant has room to park.
	p.add(a, 2)
	p.acked(p.granted(0, "a1 a2"), v.AckRequest_builder{Blocked: p.fails(a, 1)})
	d := p.granted(1, "a1 a2")
	skip(p.at[a][0])
	once.Park = []*v.ParkedEvent{p.fails(a, 1)}
	p.acked(d, once)
	d = p.granted(1, "a1 a2")
	if !slices.Equal(d.GetSkipped(), []uint32{0}) {
		t.Fatal("skipped", d.GetSkipped())
	}
	p.acked(d, v.AckRequest_builder{})
	p.progress(0, 0)
}

// checkParkSkippedAfterResume skips a listed event that was not tried again.
func checkParkSkippedAfterResume(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "park-resumed", 1)
	a := p.streams[0]
	p.add(a, 2)
	p.acked(p.granted(1, "a1 a2"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	p.pause(true)
	p.pause(false)
	pos := p.listed(p.sub)[0].GetPosition()
	if _, err := p.skip(t.Context(), pos); err != nil || pos != p.at[a][0] {
		t.Fatal(pos, err)
	}
	d := p.granted(1, "a1 a2")
	if !slices.Equal(d.GetSkipped(), []uint32{0}) {
		t.Fatal("skipped", d.GetSkipped())
	}
	p.acked(d, v.AckRequest_builder{})
	p.progress(0, 0)
}

// checkParkTurns retries a stream although new events of it keep arriving.
func checkParkTurns(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "park-turns", 1)
	a := p.streams[0]
	p.add(a, 1)
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
	time.Sleep(5 * time.Millisecond)
	for range 5 {
		p.add(a, 1)
		if p.pull(1) != nil {
			return
		}
	}
	t.Fatal("new events of the stream kept its retry waiting")
}

// checkBlockedStays acknowledges a part of a grant before the event at which
// the shard waits. That event was not tried, so its failure stays.
func checkBlockedStays(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "park-behind", 2)
	a, b := p.streams[0], p.streams[1]
	p.add(a, 1)
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	p.add(a, 1)
	p.add(b, 1)
	p.acked(p.granted(1, "b1"), v.AckRequest_builder{Blocked: p.fails(b, 1)})
	failed := p.listed(p.sub)[0].GetUpdatedMicros()
	// Stream a catches up before the shard's next turn.
	if _, err := p.skip(t.Context(), p.at[a][0]); err != nil {
		t.Fatal(err)
	}
	if got := p.listed(p.sub); len(got) != 1 || got[0].GetPosition() != "" || got[0].GetRetryMicros() > failed {
		t.Fatalf("a skipped event waits for the operator's clock: %+v", got)
	}
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{})
	p.acked(p.granted(1, "a2 b1"), v.AckRequest_builder{ThroughPosition: p.at[a][1]})
	d := p.granted(1, "b1")
	if f := failureOf(d); f.GetPosition() != p.at[b][0] || f.GetFailures() != 1 {
		t.Fatalf("failure = %v", f)
	}
	p.acked(d, v.AckRequest_builder{})
	if left := p.failure(t.Context(), false); left != nil {
		t.Fatal("the failure outlives its event", left)
	}
}

// checkRelease returns both kinds of grant without treating an outage as
// bad input. The old holder cannot acknowledge or release the next grant.
func checkRelease(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "release", 1)
	a := p.streams[0]
	p.add(a, 2)
	release := func(d *v.PullDeliveryResponse) error {
		_, err := c.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: p.sub, GrantId: d.GetGrant().GetGrantId()}.Build())
		return err
	}
	// lose is a pull whose answer does not arrive. Only its own ID ends the grant.
	lose := func(request string) {
		t.Helper()
		var d *v.PullDeliveryResponse
		for deadline := time.Now().Add(10 * time.Second); len(d.GetGrant().GetRecords()) == 0; time.Sleep(5 * time.Millisecond) {
			var err error
			if d, err = c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: p.sub, MaxParked: 1, RequestId: request}.Build()); err != nil || time.Now().After(deadline) {
				t.Fatalf("pull = %v, %v", d, err)
			}
		}
		end := func(request string) error {
			_, err := c.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: p.sub, RequestId: request}.Build())
			return err
		}
		if err := end("another"); connect.CodeOf(err) != connect.CodeAborted {
			t.Fatalf("another request released the grant: %v", err)
		}
		if err := end(request); err != nil {
			t.Fatal(err)
		}
		if err := end(request); connect.CodeOf(err) != connect.CodeAborted {
			t.Fatalf("a second release = %v", err)
		}
		if connect.CodeOf(p.ack(d, v.AckRequest_builder{})) != connect.CodeAborted {
			t.Fatal("accepted the grant of a released request")
		}
	}
	for i, parked := range []bool{false, true} {
		lose(fmt.Sprint("lost-", i))
		d := p.granted(1, "a1 a2")
		if err := release(d); err != nil {
			t.Fatal(err)
		}
		next := p.granted(1, "a1 a2")
		if !proto.Equal(failureOf(d), failureOf(next)) {
			t.Fatal("release changed the failure")
		}
		if connect.CodeOf(release(d)) != connect.CodeAborted || connect.CodeOf(p.ack(d, v.AckRequest_builder{})) != connect.CodeAborted {
			t.Fatal("accepted a released grant")
		}
		if !parked {
			p.acked(next, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
		} else {
			p.acked(next, v.AckRequest_builder{})
		}
	}
}

// checkParkLaterRelease fails events that wait for a worker which knows another event.
// Only such a worker gets them. One of a former release learns what they wait for.
func checkParkLaterRelease(t *testing.T, c urdr.Cell) {
	t.Helper()
	p := newParker(t, c, "later", 2)
	a, b := p.streams[0], p.streams[1]
	// behind pulls as a worker of a former release once every retry has come due. A pull
	// can find only events of streams that wait.
	behind := func(want string) *v.PullDeliveryResponse {
		t.Helper()
		var d *v.PullDeliveryResponse
		for range 20 {
			time.Sleep(5 * time.Millisecond)
			var err error
			if d, err = p.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: p.sub, MaxParked: 2}.Build()); err != nil {
				t.Fatal(err)
			}
			if want == "" || p.events(d) != "" {
				break
			}
		}
		if got := p.events(d); got != want {
			t.Fatalf("a worker that is behind got %q, want %q", got, want)
		}
		return d
	}
	later := func(id string, version int) *v.ParkedEvent {
		e := p.fails(id, version)
		e.SetWaiting(true)
		e.SetNeeds(laterEvent)
		return e
	}

	p.add(a, 1)
	p.acked(p.granted(2, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{later(a, 1)}})
	behind("")
	// It gets a stream that waits for another reason.
	p.add(b, 1)
	p.acked(behind("b1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(b, 1)}})
	p.acked(behind("b1"), v.AckRequest_builder{})
	retry := p.granted(2, "a1")
	// It tells what the event waited for, so the worker can ask for the others.
	if got := retry.GetFailures(); len(got) != 1 || got[0].GetNeeds() != laterEvent {
		t.Fatalf("the retry comes with %v", got)
	}
	p.acked(retry, v.AckRequest_builder{})
	p.progress(0, 0)

	// The same without room to park.
	p.add(a, 1)
	p.acked(p.granted(2, "a2"), v.AckRequest_builder{Blocked: later(a, 2)})
	behind("")
	p.acked(p.granted(2, "a2"), v.AckRequest_builder{})
	p.progress(0, 0)

	// The next failure of an event can have another reason.
	p.add(a, 1)
	p.acked(p.granted(2, "a3"), v.AckRequest_builder{Park: []*v.ParkedEvent{later(a, 3)}})
	p.acked(p.granted(2, "a3"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}})
	p.acked(behind("a3"), v.AckRequest_builder{Park: []*v.ParkedEvent{later(a, 3)}})
	behind("")
	// The failure of the later release still counts. After another one it stops.
	if got := p.listed(p.sub); len(got) != 1 || !got[0].GetWaiting() || got[0].GetFailures() != 1 || got[0].GetCountedMicros() != 0 {
		t.Fatalf("the failure before is lost: %v", got)
	}
	p.acked(p.granted(2, "a3"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 3)}, MaxRetries: new(uint32(1))})
	if got := p.listed(p.sub); len(got) != 1 || got[0].GetWaiting() || got[0].GetFailures() != 2 || got[0].GetRetryMicros() != 0 {
		t.Fatalf("the retries do not end: %v", got)
	}
	restart := func() {
		p.pause(true)
		p.pause(false)
	}
	restart()
	p.acked(behind("a3"), v.AckRequest_builder{Park: []*v.ParkedEvent{later(a, 3)}})
	behind("")
	if got := behind("").GetNeeds(); !slices.Equal(got, []string{laterEvent}) {
		t.Fatalf("the worker learns of %q", got)
	}
	// After a restart everybody tries once, because a handler can need less now.
	restart()
	p.acked(behind("a3"), v.AckRequest_builder{Park: []*v.ParkedEvent{later(a, 3)}})
	behind("")
	// Nothing waits for a later release after a skip.
	p.add(a, 1)
	if _, err := p.skip(t.Context(), p.at[a][2]); err != nil {
		t.Fatal(err)
	}
	p.acked(behind("a3 a4"), v.AckRequest_builder{})
	p.progress(0, 0)
	p.add(a, 1)
	p.acked(p.granted(2, "a5"), v.AckRequest_builder{Blocked: later(a, 5)})
	behind("")
	if _, err := p.skip(t.Context(), p.at[a][4]); err != nil {
		t.Fatal(err)
	}
	p.acked(behind("a5"), v.AckRequest_builder{})
	p.progress(0, 0)
}

// checkParkLaterRoom lets more streams wait for a later release than may wait after a
// failure. The worker that is behind goes on with the others all the same.
func checkParkLaterRoom(t *testing.T, c urdr.Cell) {
	t.Helper()
	const room = 2
	p := newParker(t, c, "laterroom", 7)
	last := len(p.streams) - 1
	waiting := func(id string) *v.ParkedEvent {
		e := p.fails(id, 1)
		e.SetWaiting(true)
		e.SetNeeds(laterEvent)
		return e
	}
	granted := func(id string) *v.PullDeliveryResponse {
		t.Helper()
		p.add(id, 1)
		d, err := p.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: p.sub, MaxParked: room}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if got, want := p.events(d), fmt.Sprintf("%c1", 'a'+slices.Index(p.streams, id)); got != want {
			t.Fatalf("a worker that is behind got %q, want %q", got, want)
		}
		if got := d.GetParkRoom(); got != room {
			t.Errorf("room for %d more failures before %s, want %d", got, id, room)
		}
		return d
	}
	for _, id := range p.streams[:last] {
		p.acked(granted(id), v.AckRequest_builder{Park: []*v.ParkedEvent{waiting(id)}})
	}
	p.acked(granted(p.streams[last]), v.AckRequest_builder{})
}
