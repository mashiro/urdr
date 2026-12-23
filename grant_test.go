package urdr_test

import (
	"context"
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// grantControl exercises both serialization orders. A grant won before a
// pause can be acknowledged. A retry must use the new generation and skips.
func grantControl(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "one", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	pos := out.GetToken()
	j, err := c.ShardOf(pos)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		sub := fmt.Sprintf("race/%%-%d", i)
		if _, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: sub}.Build()); err != nil {
			t.Fatal(err)
		}
		pull := func() (*v.PullDeliveryResponse, error) {
			return c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: sub}.Build())
		}
		pause := func(flag bool) {
			t.Helper()
			if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub, Paused: flag, Actor: "operator"}.Build()); err != nil {
				t.Fatal(err)
			}
		}
		fail := func(generation uint64, version int64) error {
			_, e := c.ApplyState(ctx, v.ApplyStateRequest_builder{Subscriber: sub, Shard: int32(j), Generation: &generation, Changes: []*v.StateChange{
				cellstate.Put(cellstate.Failing(sub), cellstate.Failure{Generation: generation, Position: pos, Error: "broken"}, version),
			}}.Build())
			return e
		}
		if err := fail(0, 0); err != nil {
			t.Fatal(err)
		}
		var d *v.PullDeliveryResponse
		var pullErr error
		done := make(chan struct{})
		race := func() { go func() { defer close(done); d, pullErr = pull() }() }
		if i == 0 {
			race()
		}
		pause(true)
		if i == 0 {
			<-done
			if pullErr != nil {
				t.Fatal(pullErr)
			}
			if id := d.GetGrant().GetGrantId(); id != "" {
				if d.GetGeneration() != 0 || !d.HasFailure() {
					t.Fatal("grant mixed generations")
				}
				if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: id}.Build()); err != nil {
					t.Fatal(err)
				}
			}
		}
		if p, err := pull(); err != nil || p.GetGrant().GetGrantId() != "" {
			t.Fatal("grant after pause", p, err)
		}
		if i == 0 {
			continue
		}
		if i == 1 {
			race()
		}
		pause(false)
		if i == 1 {
			<-done
			if pullErr != nil {
				t.Fatal(pullErr)
			}
			if d.GetGrant().GetGrantId() == "" {
				d, pullErr = pull()
			}
			if pullErr != nil || d.GetGrant().GetGrantId() == "" || d.GetGeneration() != 2 || len(d.GetSkipped()) != 0 {
				t.Fatal("stale generation", d, pullErr)
			}
			if err := fail(0, 1); connect.CodeOf(err) != connect.CodeAborted {
				t.Fatal("old failure accepted", err)
			}
			if f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: sub}.Build()); err != nil || f.HasFailure() || d.HasFailure() {
				t.Fatal("old failure remained active", f, err)
			}
			continue
		}
		if err := fail(2, 1); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			race()
		}
		if _, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: sub, Position: pos, Actor: "operator"}.Build()); err != nil {
			t.Fatal(err)
		}
		afterSkip := i == 3
		if i == 2 {
			<-done
			// PostgreSQL can skip the locked lane while SkipFailure updates
			// it. Once the update commits, the next pull must see the skip.
			afterSkip = pullErr == nil && d.GetGrant().GetGrantId() == ""
		}
		if afterSkip {
			d, pullErr = pull()
		}
		if pullErr != nil || d.GetGrant().GetGrantId() == "" || d.GetGeneration() != 2 {
			t.Fatal(d, pullErr)
		}
		if d.HasFailure() {
			if afterSkip || len(d.GetSkipped()) != 0 || d.GetFailure().GetPosition() != pos {
				t.Fatal("inconsistent pre-skip grant", d)
			}
		} else if len(d.GetSkipped()) != 1 || d.GetSkipped()[0] != 0 {
			t.Fatal("missing manual skip", d)
		}
		checkCount := func(want int) {
			t.Helper()
			ps, err := c.SubscriberProgress(ctx, []string{sub})
			if err != nil || len(ps) != 1 || ps[0].Skipped != want {
				t.Fatalf("progress %v, %v, want %d", ps, err, want)
			}
		}
		checkCount(1)
		if err := cellstate.Retry(ctx, c, sub, 0, pos, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		checkCount(0)
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ForgetRetry(ctx, v.ForgetRetryRequest_builder{Subscriber: sub, Position: pos}.Build()); err != nil {
			t.Fatal(err)
		}
		checkCount(0)
	}
}
