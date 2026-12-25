package foundationdb

import (
	"context"
	"crypto/rand"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
)

// beforeGrant commits an operator action after the grant has been staged
// but before its transaction commits. A stale snapshot must be retried.
type beforeGrant struct {
	fdb.Transactor
	action   func() error
	attempts int
}

func (db *beforeGrant) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	return db.Transactor.Transact(func(tx fdb.Transaction) (any, error) {
		db.attempts++
		out, err := f(tx)
		if err == nil && db.attempts == 1 {
			err = db.action()
		}
		return out, err
	})
}

func TestOperatorWinsBeforeGrantCommit(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	name := rand.Text()
	g, err := openGateway("/tmp/4500.cluster", name, name, 1)
	if err != nil {
		t.Fatal(err)
	}
	other, err := openGateway("/tmp/4500.cluster", name, name, 1)
	if err != nil {
		t.Fatal(err)
	}
	out, err := g.CommitDecision(ctx, decision("one", "k", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err = g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	pos := tokens.End(t, out.GetToken())
	raw := g.db
	for _, sub := range []string{"pause", "resume", "skip"} {
		t.Run(sub, func(t *testing.T) {
			if _, err := other.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: sub}.Build()); err != nil {
				t.Fatal(err)
			}
			if sub == "skip" {
				if err := other.applyPollTest(ctx, cellstate.Put(cellstate.Failing(sub), cellstate.Failure{Position: pos}, 0)); err != nil {
					t.Fatal(err)
				}
			}
			db := &beforeGrant{Transactor: raw}
			db.action = func() error {
				if sub == "skip" {
					_, e := other.ApplyState(ctx, v.ApplyStateRequest_builder{Subscriber: sub, Changes: []*v.StateChange{
						cellstate.Put(cellstate.Failing(sub), cellstate.Failure{Position: pos, Skipped: []string{pos}}, 1),
					}}.Build())
					return e
				}
				_, e := other.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub, Paused: true}.Build())
				if e == nil && sub == "resume" {
					_, e = other.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub}.Build())
				}
				return e
			}
			g.db = db
			d, err := g.pullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: sub, MaxParked: 0}.Build(), -1)
			if err != nil || db.attempts < 2 {
				t.Fatal("grant did not retry", d, err, db.attempts)
			}
			if sub == "pause" {
				if d.GetGrant().GetGrantId() != "" {
					t.Fatal("granted while paused")
				}
				return
			}
			if d.GetGrant().GetGrantId() == "" {
				t.Fatal("missing grant")
			}
			if sub == "resume" && d.GetGeneration() != 2 {
				t.Fatal("stale generation", d)
			}
			if sub == "skip" && (d.HasFailure() || len(d.GetSkipped()) != 1 || d.GetSkipped()[0] != 0) {
				t.Fatal("stale failure", d)
			}
		})
	}
}

// A stream deleted while its unread events are copied must not stay parked for
// the new subscriber.
func TestDeletionWinsBeforeParkedCopyCommit(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	name := rand.Text()
	var gs [2]*gateway
	for i := range gs {
		var err error
		if gs[i], err = openGateway("/tmp/4500.cluster", name, name, 1); err != nil {
			t.Fatal(err)
		}
	}
	g, other := gs[0], gs[1]
	out, err := g.CommitDecision(ctx, decision("one", "k", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err = g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	d, err := g.pullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "old", MaxParked: 1}.Build(), -1)
	if err != nil {
		t.Fatal(err)
	}
	failed := v.ParkedEvent_builder{Position: tokens.End(t, out.GetToken()), Error: "broken"}.Build()
	if _, err := g.Ack(ctx, v.AckRequest_builder{Subscriber: "old", GrantId: d.GetGrant().GetGrantId(), Park: []*v.ParkedEvent{failed}}.Build()); err != nil {
		t.Fatal(err)
	}
	db := &beforeGrant{Transactor: g.db, action: func() error {
		one := d.GetGrant().GetRecords()[0]
		_, err := other.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: one.GetStreamType(), StreamId: one.GetStreamId(), IgnoredSubscribers: []string{"old"}}.Build())
		return err
	}}
	g.db = db
	if _, err := g.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "new", FromSubscriber: new("old")}.Build()); err != nil || db.attempts < 2 {
		t.Fatal("the copy did not retry", err, db.attempts)
	}
	if ps, err := other.SubscriberProgress(ctx, []string{"new"}); err != nil || ps[0].Parked != 0 {
		t.Fatal(ps, err)
	}
}

// pullGrant pulls for a subscriber without a handler version.
func pullGrant(ctx context.Context, c interface {
	PullDelivery(context.Context, *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error)
}, name string) (*v.PullResponse, error) {
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name}.Build())
	return d.GetGrant(), err
}
