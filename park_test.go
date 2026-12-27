package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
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

func TestExpiredGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		celltest.CheckExpiredGrants(t, urdrtest.NewCluster(), time.Sleep)
	})
}

func TestOverdueForALaterRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		celltest.CheckOverdueForLater(t, urdrtest.NewCluster(), time.Sleep)
	})
}

// slowCell answers a wait after a delay, as a busy database does.
type slowCell struct {
	*urdrtest.Cluster
	delay time.Duration
}

func (c slowCell) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	time.Sleep(c.delay)
	return c.Cluster.Passed(ctx, r)
}

// The time that the test spends on its questions must not cost a worker its
// grant. The fake clock makes that time the same in every run.
func TestRandomParkingOnASlowCell(t *testing.T) {
	for _, delay := range []time.Duration{20 * time.Millisecond, 80 * time.Millisecond, 300 * time.Millisecond} {
		for seed := range uint64(12) {
			t.Run(fmt.Sprint(delay, "/", seed), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					celltest.CheckRandomParking(t, slowCell{urdrtest.NewCluster(), delay}, seed, false)
				})
			})
		}
	}
}

// busyCell fails the first try of each question and each renewal, as a database
// under load can.
type busyCell struct {
	slowCell
	tried map[string]bool
}

func (c busyCell) busy(request string) error {
	if c.tried[request] = !c.tried[request]; c.tried[request] {
		return connect.NewError(connect.CodeUnavailable, "busy")
	}
	return nil
}

func (c busyCell) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	if err := c.busy("passed " + r.GetToken()); err != nil {
		return nil, err
	}
	return c.slowCell.Passed(ctx, r)
}

func (c busyCell) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	if err := c.busy("event " + r.GetPosition()); err != nil {
		return nil, err
	}
	return c.slowCell.PassedEvent(ctx, r)
}

func (c busyCell) RenewGrant(ctx context.Context, r *v.RenewGrantRequest) (*v.RenewGrantResponse, error) {
	if err := c.busy("renew " + r.GetGrantId()); err != nil {
		return nil, err
	}
	return c.slowCell.RenewGrant(ctx, r)
}

func TestRandomParkingOnABusyCell(t *testing.T) {
	for seed := range uint64(12) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := busyCell{slowCell{urdrtest.NewCluster(), 80 * time.Millisecond}, map[string]bool{}}
				celltest.CheckRandomParking(t, c, seed, false)
			})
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

func pullMail(t *testing.T, c *urdrtest.Cluster) *v.PullDeliveryResponse {
	t.Helper()
	d, err := c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "mail"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// failingCluster has a subscriber "mail" whose shard waits at the event returned.
func failingCluster(t *testing.T) (*urdrtest.Cluster, string) {
	t.Helper()
	ctx := t.Context()
	c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
	pos := appendCartEvent(t, c, 1)
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "mail"}.Build()); err != nil {
		t.Fatal(err)
	}
	failed := v.ParkedEvent_builder{Position: pos, Error: "broken"}.Build()
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "mail", GrantId: pullMail(t, c).GetGrant().GetGrantId(), Blocked: failed}.Build()); err != nil {
		t.Fatal(err)
	}
	return c, pos
}

// The call reports a skip that took effect, whatever happens before it learns.
func TestSkipFailureAfterUnknownCommit(t *testing.T) {
	for name, after := range map[string]func(*testing.T, *urdrtest.Cluster){
		"running": func(*testing.T, *urdrtest.Cluster) {},
		"paused meanwhile": func(t *testing.T, c *urdrtest.Cluster) {
			if _, err := c.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: true}.Build()); err != nil {
				t.Fatal(err)
			}
		},
		"passed meanwhile": func(t *testing.T, c *urdrtest.Cluster) {
			if _, err := c.Ack(t.Context(), v.AckRequest_builder{Subscriber: "mail", GrantId: pullMail(t, c).GetGrant().GetGrantId()}.Build()); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, pos := failingCluster(t)
			res, err := cellstate.SkipFailure(t.Context(), unknownCommit{c, func() { after(t, c) }}, v.SkipFailureRequest_builder{Subscriber: "mail", Position: pos}.Build())
			if err != nil || res.GetPosition() != pos {
				t.Fatal("a recorded skip was reported as failed:", res, err)
			}
		})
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
func TestSkipFailureAfterConflict(t *testing.T) {
	c, pos := failingCluster(t)
	if _, err := cellstate.SkipFailure(t.Context(), &refusedOnce{Cluster: c}, v.SkipFailureRequest_builder{Subscriber: "mail", Position: pos}.Build()); err != nil {
		t.Fatal(err)
	}
	if d := pullMail(t, c); len(d.GetSkipped()) != 1 {
		t.Fatal("lost a skip:", d)
	}
}

// beaten has another caller skip the event first.
type beaten struct {
	*urdrtest.Cluster
	pos string
}

func (c beaten) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if _, err := cellstate.SkipFailure(ctx, c.Cluster, v.SkipFailureRequest_builder{Subscriber: "mail", Position: c.pos, Actor: "first"}.Build()); err != nil {
		return nil, err
	}
	return c.Cluster.ApplyState(ctx, r)
}

func TestSkipFailureByTwoAtOnce(t *testing.T) {
	c, pos := failingCluster(t)
	if _, err := cellstate.SkipFailure(t.Context(), beaten{c, pos}, v.SkipFailureRequest_builder{Subscriber: "mail", Position: pos, Actor: "second"}.Build()); err != nil {
		t.Fatal(err)
	}
	rs, _, err := cellstate.Requests(t.Context(), c, cellstate.RequestFilter{})
	if err != nil || len(rs) != 1 || rs[0].Actor != "first" {
		t.Fatal(rs, err)
	}
}

// A page has to fit in one message, however long the errors are.
func TestListParkedBoundsPages(t *testing.T) {
	ctx := t.Context()
	c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1})
	for i := range 7 {
		for name, size := range map[string]int{"some": 300 << 10, "one": 2 << 20} {
			f := cellstate.Failure{Stream: store.StreamRef{Type: "cart", ID: strconv.Itoa(i)}, Next: 1, Position: "p", Error: strings.Repeat("x", size)}
			if err := cellstate.Apply(ctx, c, 0, cellstate.Put(cellstate.ParkedKey(name, f.Stream), f, 0)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, want := range map[string][]int{"some": {3, 3, 1}, "one": {1, 1, 1, 1, 1, 1, 1}} {
		var pages []int
		for after := ""; ; {
			page, err := c.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: name, After: after}.Build())
			if err != nil {
				t.Fatal(err)
			}
			pages = append(pages, len(page.GetStreams()))
			if after = page.GetNext(); after == "" {
				break
			}
		}
		if !slices.Equal(pages, want) {
			t.Errorf("%s: pages of %v, want %v", name, pages, want)
		}
	}
}
