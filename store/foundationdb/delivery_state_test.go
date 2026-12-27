package foundationdb

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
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
				if err := other.applyTestState(ctx, cellstate.Put(cellstate.Failing(sub), cellstate.Failure{Position: pos}, 0)); err != nil {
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
			if sub == "skip" && (len(d.GetFailures()) > 0 || len(d.GetSkipped()) != 1 || d.GetSkipped()[0] != 0) {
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

// rerun runs a transaction again although it has committed, as the client does when
// it does not learn whether the commit succeeded. The tries after the first one do
// not commit, except the last unless that fails.
type rerun struct {
	fdb.Transactor
	tries int
	fails bool
	after func()
}

func (db *rerun) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	stop := connect.NewError(connect.CodeDataLoss, "the last try failed")
	for n := range db.tries {
		last := n == db.tries-1
		out, err := db.Transactor.Transact(func(tx fdb.Transaction) (any, error) {
			out, err := f(tx)
			if err == nil && n > 0 && (!last || db.fails) {
				err = stop
			}
			return out, err
		})
		if last {
			return out, err
		}
		if n == 0 {
			db.after()
		}
	}
	panic("no try")
}

// A pull that commits without the client knowing it leaves no grant behind,
// whatever the next tries do.
func TestAnUnknownCommitLeavesNoGrant(t *testing.T) {
	fdbtest.RequireClusters(t)
	for name, db := range map[string]*rerun{
		"granted again":             {tries: 2},
		"a try between that failed": {tries: 3},
		"failed in the end":         {tries: 2, fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, domain := t.Context(), rand.Text()
			g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
			if err != nil {
				t.Fatal(err)
			}
			// The first pull starts at a random shard. An event for each one.
			ids := map[int]string{}
			for i := 0; len(ids) < 2; i++ {
				id := fmt.Sprint("s", i)
				ids[g.shard(store.StreamRef{Type: decision(id, "k", 0, 1).GetStreamType(), ID: id})] = id
			}
			add := func(j int) {
				t.Helper()
				if _, err := g.CommitDecision(ctx, decision(ids[j], "k", 0, 1)); err != nil {
					t.Fatal(err)
				}
			}
			add(1)
			if err := g.Audit(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := g.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "sub"}.Build()); err != nil {
				t.Fatal(err)
			}
			cursor := new(laneCursor)
			cursor.turn.Store(1) // The next pull begins at shard 0.
			g.turns.Store("sub", cursor)
			raw := g.db
			db.Transactor, db.after = raw, func() { g.db = raw; add(0); g.db = db }
			g.db = db
			d, err := g.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "sub"}.Build())
			g.db = raw
			if db.fails != (err != nil) || !db.fails && len(d.GetGrant().GetRecords()) != 1 {
				t.Fatalf("pull = %v, %v", d, err)
			}
			want := 2
			if !db.fails {
				want = 1
				if _, err := g.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "sub", GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
					t.Fatal(err)
				}
			}
			for n := range want {
				d, err := g.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "sub"}.Build())
				if err != nil || len(d.GetGrant().GetRecords()) != 1 {
					t.Fatalf("pull %d of the rest = %v, %v", n, d, err)
				}
			}
		})
	}
}

// A pull that lost a shard to another process takes the next shard. What the
// winner does with its grant meanwhile must not make the pull run again.
func TestAPullThatLostAShardDoesNotConflictWithItsWinner(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx, domain := t.Context(), rand.Text()
	open := func() *gateway {
		g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
		if err != nil {
			t.Fatal(err)
		}
		if err := g.Audit(ctx); err != nil {
			t.Fatal(err)
		}
		cursor := new(laneCursor)
		cursor.turn.Store(1) // The next pull begins at shard 0.
		g.turns.Store("sub", cursor)
		return g
	}
	g, winner := open(), open()
	for i, filled := 0, map[int]bool{}; len(filled) < 2; i++ {
		id := fmt.Sprint("s", i)
		if _, err := g.CommitDecision(ctx, decision(id, "k", 0, 1)); err != nil {
			t.Fatal(err)
		}
		filled[g.shard(store.StreamRef{Type: decision(id, "k", 0, 1).GetStreamType(), ID: id})] = true
	}
	if _, err := g.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "sub"}.Build()); err != nil {
		t.Fatal(err)
	}
	shardOf := func(p *v.PullResponse) int {
		var ticket grantToken
		if json.Unmarshal([]byte(p.GetGrantId()), &ticket) != nil {
			return -1
		}
		return ticket.Shard
	}
	var won *v.PullResponse
	db := &rival{Transactor: g.db, action: func(attempt int) (err error) {
		switch attempt {
		case 1:
			if won, err = pullGrant(ctx, winner, "sub"); err == nil && shardOf(won) != 0 {
				err = fmt.Errorf("the winner got %v, want shard 0", won)
			}
		case 2:
			_, err = winner.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "sub", GrantId: won.GetGrantId()}.Build())
		}
		return err
	}}
	g.db = db
	got, err := pullGrant(ctx, g, "sub")
	if err != nil || shardOf(got) != 1 {
		t.Fatalf("the pull got %v, %v, want shard 1", got, err)
	}
	if db.attempts != 2 {
		t.Errorf("the pull ran %d times, want 2", db.attempts)
	}
}

// applyTestState changes state that ApplyState leaves to other calls.
func (g *gateway) applyTestState(ctx context.Context, change *v.StateChange) error {
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.ApplyStateResponse, error) {
		return g.applyState(tx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{change}}.Build())
	})
	return err
}
