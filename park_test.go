package urdr_test

import (
	"context"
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
			celltest.CheckRandomParking(t, urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1}), seed, true)
		})
	}
}

// unknownCommit reports a conflict for a write that took effect, as a database
// can when the connection fails during the commit.
type unknownCommit struct{ *urdrtest.Cluster }

func (c unknownCommit) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if _, err := c.Cluster.ApplyState(ctx, r); err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeAborted, "conflict")
}

func TestSkipFailureAfterUnknownCommit(t *testing.T) {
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
	res, err := cellstate.SkipFailure(ctx, unknownCommit{c}, v.SkipFailureRequest_builder{Subscriber: "mail", Position: pos}.Build())
	if err != nil || res.GetPosition() != pos {
		t.Fatal("a recorded skip was reported as failed:", res, err)
	}
}
