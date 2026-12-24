package foundationdb

import (
	"context"
	"crypto/rand"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// haltCell has one event on each of two shards.
type haltCell struct {
	*gateway
	t *testing.T
	// The stream, the position of its event and the token, by shard.
	ids, positions, tokens [2]string
}

func openHaltCell(t *testing.T) *haltCell {
	t.Helper()
	fdbtest.RequireClusters(t)
	name := rand.Text()
	g, err := openGateway("/tmp/4500.cluster", name, name, 2)
	if err != nil {
		t.Fatal(err)
	}
	c := &haltCell{gateway: g, t: t}
	for i := 0; c.tokens[0] == "" || c.tokens[1] == ""; i++ {
		id := strconv.Itoa(i)
		j := g.shard(store.StreamRef{Type: "cart", ID: id})
		if c.tokens[j] != "" {
			continue
		}
		out, err := g.CommitDecision(t.Context(), decision(id, "k", 0, 1))
		if err != nil {
			t.Fatal(err)
		}
		c.ids[j], c.positions[j], c.tokens[j] = id, tokens.End(t, out.GetToken()), out.GetToken()
	}
	c.audit()
	return c
}

func (c *haltCell) audit() {
	c.t.Helper()
	if err := c.Audit(c.t.Context()); err != nil {
		c.t.Fatal(err)
	}
}

func (c *haltCell) set(name string, raw []byte) {
	c.t.Helper()
	if _, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
		if key := c.key(0, "lane", name); raw == nil {
			tx.Clear(key)
		} else {
			tx.Set(key, raw)
		}
		return nil, nil
	}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *haltCell) lane(name string) lane {
	c.t.Helper()
	l, err := c.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return readLane(tx.Get(c.key(0, "lane", name)).MustGet())
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return l.(lane)
}

func (c *haltCell) start(name string, group *v.GroupContract, version uint64) (*v.StartSubscriberResponse, error) {
	return c.StartSubscriber(c.t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, HandlerVersion: version}.Build())
}

func (c *haltCell) register(name string, group *v.GroupContract, version uint64) string {
	c.t.Helper()
	out, err := c.start(name, group, version)
	if err != nil {
		c.t.Fatal(err)
	}
	return out.GetContractId()
}

func (c *haltCell) pull(j int, name, contract string, version uint64) (*v.PullDeliveryResponse, error) {
	return c.pullDelivery(c.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, ContractId: contract, HandlerVersion: version}.Build(), j)
}

func (c *haltCell) want(what string, err error, code connect.Code) {
	c.t.Helper()
	if connect.CodeOf(err) != code {
		c.t.Errorf("%s = %v, want %v", what, err, code)
	}
}

// superseded checks that a worker gets nothing, without an error.
func (c *haltCell) superseded(what string, d *v.PullDeliveryResponse, err error) {
	c.t.Helper()
	if err != nil || !d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
		c.t.Errorf("%s = %v, %v, want superseded", what, d, err)
	}
}

// granted checks that a worker gets the event of a shard.
func (c *haltCell) granted(what string, d *v.PullDeliveryResponse, err error) {
	c.t.Helper()
	if err != nil || len(d.GetGrant().GetRecords()) != 1 {
		c.t.Errorf("%s = %v, %v, want one event", what, d, err)
	}
}

func viewContract(revision uint64) *v.GroupContract {
	return v.GroupContract_builder{View: true, Revision: revision, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}}.Build(),
	}}.Build()
}

// damages are lanes that an audit halts: one still names its group, the
// other is unreadable.
var damages = map[string]func(l lane) []byte{
	"readable": func(l lane) []byte {
		l.Checkpoint, l.Position = 999, "bad"
		return encodeLane(l)
	},
	"mistyped":   func(lane) []byte { return []byte(`{"Checkpoint":"x","Generation":1}`) },
	"unreadable": func(lane) []byte { return []byte("corrupt") },
}

func TestHaltedLaneKeepsItsGroup(t *testing.T) {
	for damage, corrupt := range damages {
		t.Run(damage, func(t *testing.T) {
			c := openHaltCell(t)
			ctx := t.Context()
			id := c.register("list", viewContract(1), 0)
			d, err := c.pull(1, "list", id, 0)
			c.granted("the healthy shard", d, err)
			failed := v.ParkedEvent_builder{Position: c.positions[1], Error: "down"}.Build()
			if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "list", GrantId: d.GetGrant().GetGrantId(), Blocked: failed, MaxBackoffMillis: 1}.Build()); err != nil {
				t.Fatal(err)
			}
			check := func(when string) {
				t.Helper()
				workers := []string{id}
				if when == "halted" {
					workers = append(workers, "", "other")
				}
				for _, worker := range workers {
					_, err := c.pull(0, "list", worker, 0)
					c.want(when+": pull by contract "+strconv.Quote(worker), err, connect.CodeDataLoss)
				}
				d, err := c.pull(1, "list", "", 0)
				c.superseded(when+": an unregistered worker on the other shard", d, err)
				_, err = c.client().SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "list", Position: c.positions[1]}.Build())
				c.want(when+": skip on the other shard", err, connect.CodeFailedPrecondition)
				_, err = c.start("list", viewContract(2), 0)
				c.want(when+": another revision", err, connect.CodeFailedPrecondition)
				_, err = c.start("list", nil, 0)
				c.want(when+": a reactor", err, connect.CodeFailedPrecondition)
				_, err = c.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: "list", HandlerVersion: 1}.Build())
				c.want(when+": a handler version", err, connect.CodeFailedPrecondition)
				// The other shards go on after a restart.
				if out, err := c.start("list", viewContract(1), 0); err != nil || out.GetContractId() != id {
					t.Errorf("%s: a restart = %v, %v", when, out, err)
				}
			}
			c.set("list", corrupt(c.lane("list")))
			check("before the audit")
			c.audit()
			check("halted")
			if l := c.lane("list"); !l.Halted || damage == "readable" && l.ContractID != id {
				t.Errorf("the halted lane is %+v", l)
			}
			if ps, err := c.SubscriberProgress(ctx, []string{"list"}); err != nil || !ps[0].Stopped {
				t.Errorf("progress = %+v, %v", ps, err)
			}
		})
	}
}

func TestHaltedLaneKeepsItsHandlerVersion(t *testing.T) {
	for damage, corrupt := range damages {
		t.Run(damage, func(t *testing.T) {
			c := openHaltCell(t)
			c.register("mail", nil, 3)
			c.set("mail", corrupt(c.lane("mail")))
			c.audit()
			if l := c.lane("mail"); damage == "readable" && l.HandlerVersion != 3 {
				t.Errorf("the halted lane is %+v", l)
			}
			// An older release must not take the subscriber back.
			if out, err := c.start("mail", nil, 2); err != nil || out.GetHandlerVersion() != 3 {
				t.Errorf("an older release started %v, %v", out, err)
			}
			for _, version := range []uint64{0, 2, 3} {
				_, err := c.pull(0, "mail", "", version)
				c.want("the halted shard at version "+strconv.FormatUint(version, 10), err, connect.CodeDataLoss)
			}
			d, err := c.pull(1, "mail", "", 2)
			c.superseded("the older release", d, err)
			d, err = c.pull(1, "mail", "", 3)
			c.granted("the current release", d, err)
		})
	}
}

// Clearing a halted lane leaves the rest of the subscriber as it was.
func TestClearedLaneWaitsForItsGroup(t *testing.T) {
	c := openHaltCell(t)
	ctx := t.Context()
	id := c.register("list", viewContract(1), 0)
	c.register("mail", nil, 3)
	for _, name := range []string{"list", "mail"} {
		if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build()); err != nil {
			t.Fatal(err)
		}
		c.set(name, []byte("corrupt"))
	}
	c.audit()
	c.set("list", nil)
	c.set("mail", nil)
	for range 2 {
		d, err := c.pull(0, "list", "", 0)
		c.superseded("a reactor under the name of the group", d, err)
		d, err = c.pull(0, "mail", "", 0)
		c.superseded("a release without a version", d, err)
	}
	c.register("list", viewContract(1), 0)
	c.register("mail", nil, 3)
	pull := func(name string) (*v.PullDeliveryResponse, error) {
		if name == "list" {
			return c.pull(0, name, id, 0)
		}
		return c.pull(0, name, "", 3)
	}
	for _, name := range []string{"list", "mail"} {
		if d, err := pull(name); err != nil || d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
			t.Errorf("%s pulled %v, %v while paused", name, d, err)
		}
		if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name}.Build()); err != nil {
			t.Fatal(err)
		}
		d, err := pull(name)
		c.granted(name+" after the recovery", d, err)
		if d.GetGeneration() != 3 && name == "mail" || d.GetGeneration() != 2 && name == "list" {
			t.Errorf("%s has generation %d", name, d.GetGeneration())
		}
	}
}

// The start option of the next registration decides for the cleared shard alone.
func TestClearedLaneStartsWhereItsRegistrationSays(t *testing.T) {
	for _, fromNow := range []bool{false, true} {
		t.Run("fromNow="+strconv.FormatBool(fromNow), func(t *testing.T) {
			c := openHaltCell(t)
			id := c.register("list", viewContract(1), 0)
			c.set("list", nil)
			if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "list", Contract: viewContract(1), FromNow: &fromNow}.Build()); err != nil {
				t.Fatal(err)
			}
			d, err := c.pull(1, "list", id, 0)
			c.granted("the other shard", d, err)
			d, err = c.pull(0, "list", id, 0)
			if !fromNow {
				c.granted("the cleared shard", d, err)
			} else if err != nil || d.GetSuperseded() || len(d.GetGrant().GetRecords()) != 0 {
				t.Errorf("the cleared shard = %v, %v, want nothing to read", d, err)
			}
		})
	}
}

// A wrong start would tell a wait that the subscriber never gets an event, or
// that it already did.
func TestDamagedStartHaltsTheLane(t *testing.T) {
	c := openHaltCell(t)
	ctx := t.Context()
	fromNow := true
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "mail", FromNow: &fromNow}.Build()); err != nil {
		t.Fatal(err)
	}
	first := c.lane("mail")
	out, err := c.CommitDecision(ctx, decision(c.ids[0], "k2", 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	second := tokens.End(t, out.GetToken())
	d, err := c.pull(0, "mail", "", 0)
	c.granted("the second event", d, err)
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	last := c.lane("mail")
	if first.Start != c.positions[0] || last.Start != first.Start || last.Position != second {
		t.Fatalf("the lane went from %+v to %+v", first, last)
	}
	passed := func() error {
		_, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "mail", Token: c.tokens[0]}.Build())
		return err
	}
	for _, healthy := range []lane{first, last} {
		c.set("mail", encodeLane(healthy))
		c.audit()
		if l := c.lane("mail"); l.Halted || passed() != nil {
			t.Errorf("a healthy lane was halted: %+v, %v", l, passed())
		}
	}
	unread := first
	unread.Checkpoint, unread.Position = 0, ""
	for name, damage := range map[string]struct {
		lane
		start string
	}{
		"unreadable":           {last, "bad"},
		"of another shard":     {last, c.positions[1]},
		"after the checkpoint": {first, second},
		"before any event":     {unread, first.Start},
		// A checksum does not help against a release that forgets the start.
		"not written":                  {last, ""},
		"not written before any event": {unread, ""},
	} {
		t.Run(name, func(t *testing.T) {
			l := damage.lane
			l.Start = damage.start
			c.set("mail", encodeLane(l))
			c.want("Passed before the audit", passed(), connect.CodeDataLoss)
			_, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "mail", Position: c.positions[0]}.Build())
			c.want("PassedEvent before the audit", err, connect.CodeDataLoss)
			if l.Position != second { // It has an event to get.
				_, err = c.pull(0, "mail", "", 0)
				c.want("a pull before the audit", err, connect.CodeDataLoss)
			}
			_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "copy", FromSubscriber: new("mail")}.Build())
			c.want("a copy before the audit", err, connect.CodeDataLoss)
			c.audit()
			if l := c.lane("mail"); !l.Halted {
				t.Errorf("the audit left %+v", l)
			}
			c.want("Passed after the audit", passed(), connect.CodeDataLoss)
			_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "copy", FromSubscriber: new("mail")}.Build())
			c.want("a copy after the audit", err, connect.CodeDataLoss)
			if err := c.Check(ctx); err != nil {
				t.Error("the Cell stopped:", err)
			}
		})
	}
}

// A worker looks at every shard in one pull. Wherever it begins, a damaged lane
// neither hides an event of another shard nor goes unnoticed.
func TestPullGoesOnAfterADamagedLane(t *testing.T) {
	fdbtest.RequireClusters(t)
	const shards = 8
	ctx := t.Context()
	for damage, corrupt := range damages {
		for _, audited := range []bool{false, true} {
			t.Run(damage+" audited="+strconv.FormatBool(audited), func(t *testing.T) {
				name := rand.Text()
				g, err := openGateway("/tmp/4500.cluster", name, name, shards)
				if err != nil {
					t.Fatal(err)
				}
				c := &haltCell{gateway: g, t: t}
				id := ""
				for i := 0; id == "" || g.shard(store.StreamRef{Type: "cart", ID: id}) != 1; i++ {
					id = strconv.Itoa(i)
				}
				contract := c.register("list", viewContract(1), 0)
				c.set("list", corrupt(c.lane("list")))
				c.audit()
				if !audited {
					c.set("list", corrupt(lane{Generation: 1, ContractID: contract}))
				}
				cursor := new(laneCursor)
				g.turns.Store("list", cursor)
				pull := func(start int, contract string) (*v.PullDeliveryResponse, error) {
					cursor.turn.Store(uint64(start + shards - 1))
					return c.pull(-1, "list", contract, 0)
				}
				for start := range shards {
					for _, ready := range []bool{false, true} {
						_, err := pull(start, contract)
						c.want("an idle pull from shard "+strconv.Itoa(start), err, connect.CodeDataLoss)
						version := uint64(2 * start)
						if ready {
							version++
						}
						if _, err := c.CommitDecision(ctx, decision(id, strconv.FormatUint(version, 10), version, 1)); err != nil {
							t.Fatal(err)
						}
						cursor.firstReady.Store(ready)
						d, err := pull(start, contract)
						c.granted("a pull from shard "+strconv.Itoa(start), d, err)
						if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "list", GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
							t.Fatal(err)
						}
					}
					d, err := pull(start, "other")
					c.superseded("a worker of another contract", d, err)
				}
				_, err = c.pull(0, "list", contract, 0)
				c.want("a pull of the damaged shard", err, connect.CodeDataLoss)
				if d, err := c.pull(1, "list", contract, 0); err != nil || d.GetGrant().GetGrantId() != "" {
					t.Errorf("a pull of the other shard = %v, %v", d, err)
				}
			})
		}
	}
}

// staleAudit lets an operator act after the audit read a damaged lane.
type staleAudit struct {
	fdb.Transactor
	before func()
}

func (db *staleAudit) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	if act := db.before; act != nil {
		db.before = nil
		act()
	}
	return db.Transactor.Transact(f)
}

func TestAuditLeavesARepairedLane(t *testing.T) {
	for _, when := range []string{"before the halt", "during the halt"} {
		t.Run(when, func(t *testing.T) {
			c := openHaltCell(t)
			id := c.register("list", viewContract(1), 0)
			healthy := c.lane("list")
			c.set("list", []byte("corrupt"))
			raw := c.db
			repair := func() {
				if _, err := raw.Transact(func(tx fdb.Transaction) (any, error) {
					tx.Set(c.key(0, "lane", "list"), encodeLane(healthy))
					return nil, nil
				}); err != nil {
					t.Error(err)
				}
			}
			if when == "before the halt" {
				c.db = &staleAudit{Transactor: raw, before: repair}
			} else {
				c.db = &beforeGrant{Transactor: raw, action: func() error { repair(); return nil }}
			}
			if err := c.auditLanes(context.WithoutCancel(t.Context()), 0); err != nil {
				t.Fatal(err)
			}
			c.db = raw
			if l := c.lane("list"); l.Halted {
				t.Fatal("the audit halted a repaired lane")
			}
			d, err := c.pull(0, "list", id, 0)
			c.granted("the repaired lane", d, err)
		})
	}
}
