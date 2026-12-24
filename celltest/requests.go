package celltest

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// checkRequests reads what operators did in pages, of all subscribers and of one.
func checkRequests(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	p := newParker(t, c, "requests", 1)
	a := p.streams[0]
	p.add(a, 1)
	p.pause(true)
	p.pause(false)
	p.acked(p.granted(1, "a1"), v.AckRequest_builder{Park: []*v.ParkedEvent{p.fails(a, 1)}})
	if _, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: p.sub, Position: p.at[a][0], Actor: "ops"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: p.sub + "/2", Paused: true, Actor: "ops"}.Build()); err != nil {
		t.Fatal(err)
	}
	read := func(f cellstate.RequestFilter) (kinds []cellstate.RequestKind) {
		t.Helper()
		f.Limit = 1
		for {
			page, next, err := cellstate.Requests(ctx, c, f)
			if err != nil || len(page) > 1 {
				t.Fatal(page, err)
			}
			for _, r := range page {
				kinds = append(kinds, r.Kind)
			}
			if next == 0 {
				return kinds
			}
			f.Before = next
		}
	}
	const pause, resume, skip = cellstate.RequestPause, cellstate.RequestResume, cellstate.RequestSkipFailed
	if got := read(cellstate.RequestFilter{}); !slices.Equal(got, []cellstate.RequestKind{pause, skip, resume, pause}) {
		t.Fatal("all requests:", got)
	}
	if got := read(cellstate.RequestFilter{Name: p.sub}); !slices.Equal(got, []cellstate.RequestKind{skip, resume, pause}) {
		t.Fatal("requests of one subscriber:", got)
	}
	all, _, err := cellstate.Requests(ctx, c, cellstate.RequestFilter{})
	if err != nil {
		t.Fatal(err)
	}
	between := cellstate.RequestFilter{Since: all[2].RequestedAt, Until: all[0].RequestedAt}
	if got := read(between); !slices.Equal(got, []cellstate.RequestKind{skip, resume}) {
		t.Fatal("requests of a period:", got)
	}
	if _, _, err := cellstate.Requests(ctx, c, cellstate.RequestFilter{Limit: 1001}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
}
