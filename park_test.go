package urdr_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/urdrtest"
)

// Workers here also crash and answer after their lease, on a fake clock.
func TestRandomParkingWithCrashes(t *testing.T) {
	for seed := range uint64(1000) {
		synctest.Test(t, func(t *testing.T) {
			c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
			celltest.CheckRandomParking(t, c, seed, true)
			// ReadFailure hides what an older generation left behind.
			left, err := c.ScanState(t.Context(), v.ScanStateRequest_builder{Prefix: "failing/", Limit: 1}.Build())
			if err != nil || len(left.GetEntries()) != 0 {
				t.Fatal("a failure stays:", left, err)
			}
		})
	}
}

// unknownCommit reports a conflict for a write that took effect, as a database
// can when the connection fails during the commit.
type unknownCommit struct {
	*urdrtest.Cluster
	after func()
}

func (c unknownCommit) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if _, err := c.Cluster.ApplyState(ctx, r); err != nil {
		return nil, err
	}
	c.after()
	return nil, connect.NewError(connect.CodeAborted, "conflict")
}

func TestSkipFailureAfterUnknownCommit(t *testing.T) {
	t.Run("running", func(t *testing.T) { skipAfterUnknownCommit(t, false) })
	t.Run("paused meanwhile", func(t *testing.T) { skipAfterUnknownCommit(t, true) })
}

func skipAfterUnknownCommit(t *testing.T, pause bool) {
	ctx := t.Context()
	c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
	pos := appendCartEvent(t, c, 1)
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "mail"}.Build()); err != nil {
		t.Fatal(err)
	}
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "mail"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	failed := v.ParkedEvent_builder{Position: pos, Error: "broken"}.Build()
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId(), Blocked: failed}.Build()); err != nil {
		t.Fatal(err)
	}
	after := func() {
		if pause {
			if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: true}.Build()); err != nil {
				t.Fatal(err)
			}
		}
	}
	res, err := cellstate.SkipFailure(ctx, unknownCommit{c, after}, v.SkipFailureRequest_builder{Subscriber: "mail", Position: pos}.Build())
	if err != nil || res.GetPosition() != pos {
		t.Fatal("a recorded skip was reported as failed:", res, err)
	}
}

// refusedOnce reports a conflict for the first write, which has no effect.
type refusedOnce struct {
	*urdrtest.Cluster
	refused bool
}

func (c *refusedOnce) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if !c.refused {
		c.refused = true
		return nil, connect.NewError(connect.CodeAborted, "conflict")
	}
	return c.Cluster.ApplyState(ctx, r)
}

// A worker acknowledges an event after a skip that reports success, so a
// conflict must not pass for one.
func TestSkipEventAfterConflict(t *testing.T) {
	ctx := t.Context()
	c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
	req := v.SkipEventRequest_builder{Subscriber: "mail", Position: appendCartEvent(t, c, 1), Actor: "urdr"}
	skipped := func() bool {
		t.Helper()
		page, err := c.ListSkipped(ctx, v.ListSkippedRequest_builder{Subscriber: "mail"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return len(page.GetEvents()) != 0
	}
	req.Generation = new(uint64)
	if _, err := cellstate.SkipEvent(ctx, &refusedOnce{Cluster: c}, req.Build()); connect.CodeOf(err) != connect.CodeAborted || skipped() {
		t.Fatal("gave up after a conflict:", err)
	}
	req.Generation = nil
	if _, err := cellstate.SkipEvent(ctx, &refusedOnce{Cluster: c}, req.Build()); err != nil || !skipped() {
		t.Fatal("lost a skip:", err)
	}
	if _, err := cellstate.SkipEvent(ctx, unknownCommit{c, func() {}}, req.Build()); err != nil {
		t.Fatal(err)
	}
}

// A page has to fit in one message, however long the errors are.
func TestListSkippedBoundsPages(t *testing.T) {
	ctx := t.Context()
	c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
	for i := range uint64(7) {
		pos := appendCartEvent(t, c, i+1)
		for name, size := range map[string]int{"some": 300 << 10, "one": 2 << 20} {
			if _, err := c.SkipEvent(ctx, v.SkipEventRequest_builder{Subscriber: name, Position: pos, Error: strings.Repeat("x", size)}.Build()); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, want := range map[string][]int{"some": {3, 3, 1}, "one": {1, 1, 1, 1, 1, 1, 1}} {
		var pages []int
		for after := ""; ; {
			page, err := c.ListSkipped(ctx, v.ListSkippedRequest_builder{Subscriber: name, After: after}.Build())
			if err != nil {
				t.Fatal(err)
			}
			pages = append(pages, len(page.GetEvents()))
			if after = page.GetNext(); after == "" {
				break
			}
		}
		if !slices.Equal(pages, want) {
			t.Errorf("%s: pages of %v, want %v", name, pages, want)
		}
	}
}
