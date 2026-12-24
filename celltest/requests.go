package celltest

import (
	"slices"
	"strings"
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

// operator names who asks for the stages of an operation.
const operator = "user:7"

// history compares what the Cell has recorded about an operation, as "kind name
// stage", the oldest first.
func history(t *testing.T, c urdr.Cell, operation string, want ...string) {
	t.Helper()
	log, _, err := cellstate.Requests(t.Context(), c, cellstate.RequestFilter{Operation: operation})
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(log)
	var got []string
	for i, r := range log {
		got = append(got, strings.Join(strings.Fields(string(r.Kind)+" "+r.Name+" "+r.Stage), " "))
		if r.Actor != operator || r.Operation != operation {
			t.Fatalf("request %+v of %q", r, operation)
		}
		if i > 0 && !r.RequestedAt.After(log[i-1].RequestedAt) {
			t.Fatalf("%+v is not after %+v", r, log[i-1])
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the history of %q has\n%s\nwant\n%s", operation, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
