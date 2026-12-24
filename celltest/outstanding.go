package celltest

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func outstanding(t *testing.T, c urdr.Cell, name string) urdr.Outstanding {
	t.Helper()
	ps, err := c.SubscriberProgress(t.Context(), []string{name})
	if err != nil || len(ps) != 1 {
		t.Fatal(ps, err)
	}
	o := ps[0].Outstanding
	for what, set := range map[string][2]bool{
		"oldest":  {o.Oldest != "", !o.OldestAt.IsZero()},
		"full":    {o.FullShards > 0, !o.FullSince.IsZero()},
		"waiting": {o.Waiting > 0, !o.WaitingSince.IsZero()},
		"unknown": {o.UnknownSends > 0, !o.UnknownSince.IsZero()},
	} {
		if set[0] != set[1] {
			t.Fatalf("%s has a time without a value, or the reverse: %+v", what, o)
		}
	}
	return o
}

// checkOutstanding follows what a subscriber has not resolved while streams are
// parked, retried and skipped.
func checkOutstanding(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "outstanding", 3)
	a, b, last := p.streams[0], p.streams[1], p.streams[2]
	see := func(oldest string, full, waiting int, skips uint64) urdr.Outstanding {
		t.Helper()
		o := outstanding(t, c, p.sub)
		if o.Oldest != oldest || o.FullShards != full || o.Waiting != waiting || o.OperatorSkips != skips {
			t.Fatalf("got %+v, want %q, %d full, %d waiting and %d skips", o, oldest, full, waiting, skips)
		}
		return o
	}
	skip := func(pos, actor string) {
		t.Helper()
		p.tick()
		if _, err := c.SkipFailure(t.Context(), v.SkipFailureRequest_builder{Subscriber: p.sub, Position: pos, Actor: actor}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	see("", 0, 0, 0)
	for _, id := range p.streams {
		p.add(id, 1)
	}
	see(p.at[a][0], 0, 0, 0)

	// The two failures fill the parking, and the checkpoint passes all three.
	p.acked(p.granted(2, "a1 b1 c1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1), p.fails(b, 1)}, MaxRetries: new(uint32(0))})
	full := see(p.at[a][0], 1, 0, 0)
	if age := time.Since(full.FullSince); age < -time.Minute || age > time.Minute {
		t.Fatal("full since", full.FullSince)
	}
	// Another failure of the retry is not another beginning.
	p.pause(true)
	p.pause(false)
	p.acked(p.granted(2, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: new(uint32(0))})
	if again := see(p.at[a][0], 1, 0, 0); !again.FullSince.Equal(full.FullSince) {
		t.Fatalf("full since %v, and before since %v", again.FullSince, full.FullSince)
	}
	// Stream b is due since the resume.
	p.acked(p.granted(2, "b1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(b, 1)}, MaxRetries: new(uint32(0))})

	// A skip counts once, when the acknowledgement of its event commits.
	skip(p.at[a][0], "operator")
	see(p.at[a][0], 1, 0, 0)
	d := p.granted(2, "a1")
	p.skipped(d, 0)
	p.acked(d, v.AckRequest_builder{})
	see(p.at[b][0], 0, 0, 1)
	if err := p.ack(d, v.AckRequest_builder{}); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("acknowledged twice:", err)
	}
	// A worker that gives up is no operator.
	skip(p.at[b][0], "urdr")
	p.acked(p.granted(2, "b1"), v.AckRequest_builder{})
	see("", 0, 0, 1)

	// An event that waits for a View has not failed. Without parking it holds
	// the shard.
	p.add(last, 1)
	waits := p.fails(last, 2)
	waits.SetWaiting(true)
	p.acked(p.granted(0, "c2"), v.AckRequest_builder{Blocked: waits})
	see(p.at[last][1], 0, 1, 1)
	p.acked(p.granted(2, "c2"), v.AckRequest_builder{Park: []*v.ParkedEvent{waits}})
	see(p.at[last][1], 0, 1, 1)
	// The shard goes on without it. An operator skips an event that blocks it.
	p.add(a, 1)
	p.acked(p.granted(0, "a2"), v.AckRequest_builder{Blocked: p.fails(a, 2)})
	see(p.at[last][1], 0, 1, 1)
	skip(p.at[a][1], "operator")
	p.acked(p.granted(0, "a2"), v.AckRequest_builder{})
	see(p.at[last][1], 0, 1, 2)
	// The resume makes the parked stream due.
	p.pause(true)
	p.pause(false)
	p.acked(p.granted(0, "c2"), v.AckRequest_builder{})
	see("", 0, 0, 2)
}
