package celltest

import (
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// CheckExpiredGrants answers a grant after its lease. The Cell must refuse
// each answer and deliver the events again, because another worker may have
// them by then. forward moves the clock by which the Cell ends a lease.
func CheckExpiredGrants(t *testing.T, c urdr.Cell, forward func(time.Duration)) {
	t.Helper()
	const (
		lease  = 10 * time.Second
		early  = 8 * time.Second // FoundationDB refuses a second before the end.
		behind = 2 * time.Second // It also waits longer before it delivers again.
		oldest = 5 * time.Minute
	)
	p := newParker(t, c, "lease", 2)
	a, b := p.streams[0], p.streams[1]
	p.add(a, 2)
	p.add(b, 1)
	type answer func(*v.PullDeliveryResponse) error
	ack := func(r v.AckRequest_builder) answer {
		return func(d *v.PullDeliveryResponse) error { return p.ack(d, r) }
	}
	renew := func(d *v.PullDeliveryResponse) error {
		_, err := p.RenewGrant(t.Context(), v.RenewGrantRequest_builder{Subscriber: p.sub, GrantId: d.GetGrant().GetGrantId()}.Build())
		return err
	}
	release := func(d *v.PullDeliveryResponse) error {
		_, err := p.ReleaseGrant(t.Context(), v.ReleaseGrantRequest_builder{Subscriber: p.sub, GrantId: d.GetGrant().GetGrantId()}.Build())
		return err
	}
	never := new(uint32(0))
	expire := func(events string, parked int, left uint64, answers map[string]answer) {
		t.Helper()
		for name, answer := range answers {
			d := p.granted(1, events)
			forward(lease)
			if err := answer(d); connect.CodeOf(err) != connect.CodeAborted {
				t.Fatalf("%s of %s after the lease: %v, want Aborted", name, events, err)
			}
			p.progress(parked, left)
			forward(behind)
		}
	}
	expire("a1 a2 b1", 0, 3, map[string]answer{
		"an acknowledgement":         ack(v.AckRequest_builder{}),
		"a partial acknowledgement":  ack(v.AckRequest_builder{ThroughPosition: p.at[a][0]}),
		"an acknowledgement, parked": ack(v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}, MaxRetries: never}),
		"an acknowledgement, failed": ack(v.AckRequest_builder{Blocked: p.fails(a, 1)}),
		"a renewal":                  renew,
		"a return":                   release,
	})

	// A renewal keeps the grant, but only until it is too old.
	d := p.granted(1, "a1 a2 b1")
	for age := early; age < oldest; age += early {
		forward(early)
		if err := renew(d); err != nil {
			t.Fatalf("a renewal after %v: %v", age, err)
		}
	}
	forward(early)
	if err := renew(d); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("a renewal after %v: %v, want Aborted", oldest, err)
	}
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})

	// The retry of a parked stream has a grant of its own kind.
	forward(behind)
	expire("a1 a2", 1, 2, map[string]answer{
		"an acknowledgement":         ack(v.AckRequest_builder{}),
		"an acknowledgement, failed": ack(v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}}),
		"a renewal":                  renew,
		"a return":                   release,
	})
	p.acked(p.granted(1, "a1 a2"), v.AckRequest_builder{})
	p.progress(0, 0)
}

// CheckOverdueForLater leaves an event that waits for one of another stream, which only a
// later release knows, to nobody but a worker of a former one. That one gets it after a
// while, because the other stream can be gone. forward moves the clock by
// which the Cell retries events.
func CheckOverdueForLater(t *testing.T, c urdr.Cell, forward func(time.Duration)) {
	t.Helper()
	p := newParker(t, c, "overdue", 1)
	a := p.streams[0]
	for i, ack := range []func(*v.ParkedEvent) v.AckRequest_builder{
		func(e *v.ParkedEvent) v.AckRequest_builder { return v.AckRequest_builder{Park: []*v.ParkedEvent{e}} },
		func(e *v.ParkedEvent) v.AckRequest_builder { return v.AckRequest_builder{Blocked: e} },
	} {
		p.add(a, 1)
		want := fmt.Sprint("a", i+1)
		later := p.fails(a, i+1)
		later.SetWaiting(true)
		later.SetNeeds(laterEvent)
		later.SetElsewhere(i == 0) // A shard that waits goes on without that.
		p.acked(p.granted(1, want), ack(later))
		// A worker that knows the event needs no such time.
		p.acked(p.granted(1, want), ack(later))
		behind := func(want string) *v.PullDeliveryResponse {
			t.Helper()
			d, err := p.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: p.sub, MaxParked: 1}.Build())
			if err != nil {
				t.Fatal(err)
			}
			if got := p.events(d); got != want {
				t.Fatalf("case %d: a worker that is behind got %q, want %q", i, got, want)
			}
			return d
		}
		forward(10 * time.Second)
		behind("")
		forward(25 * time.Second)
		p.acked(behind(want), v.AckRequest_builder{})
		p.progress(0, 0)
	}
}
