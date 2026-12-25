package foundationdb

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"slices"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// raw returns the stored lane of shard zero.
func (c *haltCell) raw(name string) []byte {
	c.t.Helper()
	raw, err := c.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.Get(c.key(0, "lane", name)).MustGet(), nil
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return raw.([]byte)
}

// rewrite changes the fields of a stored lane and nothing else.
func rewrite(t *testing.T, raw []byte, change func(fields map[string]any)) []byte {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var fields map[string]any
	if err := d.Decode(&fields); err != nil {
		t.Fatal(err)
	}
	change(fields)
	rest := raw[d.InputOffset():]
	return append(encode(fields), rest...)
}

func (c *haltCell) begin(name string, r v.StartSubscriberRequest_builder) {
	c.t.Helper()
	r.Subscriber = name
	if _, err := c.StartSubscriber(c.t.Context(), r.Build()); err != nil {
		c.t.Fatal(name, err)
	}
}

// A lane that lost a field, or got another valid value for one, still parses.
// Its start would tell a wait that the subscriber handled an event it never
// gets, and its count hides a parked stream.
func TestRewrittenLaneIsDamaged(t *testing.T) {
	for name, change := range map[string]func(c *clearedCell, fields map[string]any){
		"without a start":        func(_ *clearedCell, fields map[string]any) { delete(fields, "Start") },
		"with an earlier start":  func(c *clearedCell, fields map[string]any) { fields["Start"] = c.positions["a1"] },
		"without a parked count": func(_ *clearedCell, fields map[string]any) { delete(fields, "Parked") },
		"without a contract":     func(_ *clearedCell, fields map[string]any) { fields["ContractID"] = "other" },
		"paused":                 func(_ *clearedCell, fields map[string]any) { fields["Paused"] = true },
	} {
		t.Run(name, func(t *testing.T) {
			c := openClearedCell(t)
			ctx := t.Context()
			c.set("copy2", rewrite(t, c.raw("copy2"), func(fields map[string]any) { change(c, fields) }))
			check := func(when string) {
				t.Helper()
				for event, token := range c.tokens {
					_, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "copy2", Token: token}.Build())
					c.want(when+": Passed of "+event, err, connect.CodeDataLoss)
					_, err = c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "copy2", Position: c.positions[event]}.Build())
					c.want(when+": PassedEvent of "+event, err, connect.CodeDataLoss)
				}
				_, err := c.pull(0, "copy2", "", 0)
				c.want(when+": a pull", err, connect.CodeDataLoss)
				_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "copy3", FromSubscriber: new("copy2")}.Build())
				c.want(when+": a copy", err, connect.CodeDataLoss)
				if ps, err := c.SubscriberProgress(ctx, []string{"copy2"}); err != nil || !ps[0].Stopped {
					t.Errorf("%s: progress = %+v, %v", when, ps, err)
				}
			}
			check("before the audit")
			c.audit()
			if l := c.lane("copy2"); !l.Halted {
				t.Errorf("the audit left %+v", l)
			}
			check("after the audit")
			if err := c.Check(ctx); err != nil {
				t.Error("the Cell stopped:", err)
			}
			// The other shard goes on.
			d, err := c.pull(1, "copy2", "", 0)
			if err != nil || d.GetSuperseded() {
				t.Errorf("a pull of the healthy shard = %v, %v", d, err)
			}
		})
	}
}

// Every way to start or to wait leaves a lane that an audit accepts.
func TestAuditAcceptsEveryStart(t *testing.T) {
	c := openHaltCell(t)
	ctx := t.Context()
	yes := true
	domain := rand.Text()
	g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
	if err != nil {
		t.Fatal(err)
	}
	for name, cell := range map[string]*haltCell{"written": c, "empty": {gateway: g, t: t}} {
		t.Run(name, func(t *testing.T) {
			cell.audit()
			cell.begin("first", v.StartSubscriberRequest_builder{})
			cell.begin("now", v.StartSubscriberRequest_builder{FromNow: &yes})
			cell.begin("copy", v.StartSubscriberRequest_builder{FromSubscriber: new("first")})
			cell.begin("copy of now", v.StartSubscriberRequest_builder{FromSubscriber: new("now")})
			cell.begin("paused", v.StartSubscriberRequest_builder{})
			for _, name := range []string{"paused", "waiting"} {
				if _, err := cell.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build()); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := cell.pull(0, "pulled", "", 0); err != nil {
				t.Fatal(err)
			}
			cell.audit()
			for _, name := range []string{"first", "now", "copy", "copy of now", "paused", "waiting", "pulled"} {
				if l := cell.lane(name); l.Halted {
					t.Errorf("the audit halted %s: %s", name, l.Damaged)
				}
			}
			if ps, err := cell.SubscriberProgress(ctx, []string{"first", "now", "copy", "copy of now", "paused", "waiting", "pulled"}); err != nil {
				t.Error(err)
			} else {
				for _, p := range ps {
					if p.Stopped {
						t.Errorf("%s is stopped: %v", p.Name, p.Err)
					}
				}
			}
			for _, reader := range []string{"first", "copy"} {
				if got, err := cell.pull(0, reader, "", 0); err != nil || (got.GetGrant().GetGrantId() != "") != (name == "written") {
					t.Errorf("%s pulled %v, %v", reader, got, err)
				}
			}
			for _, name := range []string{"now", "copy of now"} {
				if got, err := cell.pull(0, name, "", 0); err != nil || got.GetGrant().GetGrantId() != "" {
					t.Errorf("%s pulled %v, %v", name, got, err)
				}
			}
		})
	}
}

// clearLanes removes the lanes of a subscriber, as an operator does.
func (c *haltCell) clearLanes(name string, shards ...int) {
	c.t.Helper()
	if _, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
		for _, j := range shards {
			tx.Clear(c.key(j, "lane", name))
		}
		return nil, nil
	}); err != nil {
		c.t.Fatal(err)
	}
}

// An operator clears lanes while a worker still runs. The worker must not start
// them at the first event of the log, whatever the registration said.
func TestClearedReactorWaitsForItsRegistration(t *testing.T) {
	yes := true
	starts := map[string]v.StartSubscriberRequest_builder{
		"from now":            {FromNow: &yes},
		"from a reactor":      {FromSubscriber: new("source")},
		"from the beginning":  {},
		"at a version":        {FromNow: &yes, HandlerVersion: 2},
		"without registering": {},
	}
	for name, start := range starts {
		for _, all := range []bool{false, true} {
			for _, paused := range []bool{false, true} {
				t.Run(name+" all="+strconv.FormatBool(all)+" paused="+strconv.FormatBool(paused), func(t *testing.T) {
					c := openHaltCell(t)
					ctx := t.Context()
					clock := newTestClock(time.Now())
					c.setClock(clock.Now)
					version := start.HandlerVersion
					pull := func(j int) (*v.PullDeliveryResponse, error) { return c.pull(j, "mail", "", version) }
					ack := func(d *v.PullDeliveryResponse) error {
						_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId()}.Build())
						return err
					}
					c.begin("source", v.StartSubscriberRequest_builder{FromNow: &yes})
					if name == "without registering" {
						d, err := pull(0)
						c.granted("the first grant", d, err)
						if err := ack(d); err != nil {
							t.Fatal(err)
						}
					} else {
						c.begin("mail", start)
					}
					// A grant from before the clearing.
					if _, err := c.CommitDecision(ctx, decision(c.ids[0], "old", 1, 1)); err != nil {
						t.Fatal(err)
					}
					held, err := pull(0)
					if err != nil || held.GetGrant().GetGrantId() == "" {
						t.Fatal(held, err)
					}
					cleared := []int{0}
					if all {
						cleared = []int{0, 1}
					}
					c.clearLanes("mail", cleared...)
					if paused {
						for _, on := range []bool{true, false} {
							if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: on}.Build()); err != nil {
								t.Fatal(err)
							}
						}
					}
					for range 3 {
						clock.Add(time.Minute)
						c.audit()
						for _, j := range []int{0, -1} {
							if j < 0 && !all {
								continue // The other shard has events for it.
							}
							d, err := c.pull(j, "mail", "", version)
							c.want("a pull of shard "+strconv.Itoa(j), err, connect.CodeFailedPrecondition)
							if d.GetGrant().GetGrantId() != "" {
								t.Fatalf("a worker got %v", d)
							}
						}
						c.want("the old grant", ack(held), connect.CodeAborted)
						_, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "mail", GrantId: held.GetGrant().GetGrantId()}.Build())
						c.want("renewing the old grant", err, connect.CodeAborted)
					}
					if !all {
						// The other shard goes on, whichever lane the worker looks at
						// first.
						for i := range 4 {
							out, err := c.CommitDecision(ctx, decision(c.ids[1], "more"+strconv.Itoa(i), uint64(1+i), 1))
							if err != nil {
								t.Fatal(out, err)
							}
							d, err := pull(-1)
							if err != nil || d.GetSuperseded() || len(d.GetGrant().GetRecords()) == 0 {
								t.Fatalf("the healthy shard = %v, %v", d, err)
							}
							if err := ack(d); err != nil {
								t.Fatal(err)
							}
						}
					}

					c.begin("mail", start)
					c.want("the old grant after the start", ack(held), connect.CodeAborted)
					d, err := pull(0)
					if start.FromNow != nil {
						if err != nil || d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
							t.Errorf("a worker got %v, %v from before the start", d, err)
						}
						if _, err := c.CommitDecision(ctx, decision(c.ids[0], "new", 2, 1)); err != nil {
							t.Fatal(err)
						}
						d, err = pull(0)
					}
					want := map[string]int{"from now": 1, "at a version": 1, "from a reactor": 1}[name]
					if want == 0 {
						want = 2
					}
					if err != nil || len(d.GetGrant().GetRecords()) != want {
						t.Errorf("after the start: %v, %v, want %d events", d, err, want)
					}
				})
			}
		}
	}
}

// The next start decides which steps of unacknowledged events stay. A worker
// that starts deletes those of the events that the subscriber has passed.
func TestClearedLaneKeepsStepsOfItsNewRange(t *testing.T) {
	yes := true
	for name, tt := range map[string]struct {
		start v.StartSubscriberRequest_builder
		keeps []string
	}{
		"from now":           {v.StartSubscriberRequest_builder{FromNow: &yes}, nil},
		"from the beginning": {v.StartSubscriberRequest_builder{}, []string{"a1", "a2", "b1"}},
		"from a reactor":     {v.StartSubscriberRequest_builder{FromSubscriber: new("source")}, []string{"a2"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := openClearedCell(t)
			c.begin("copy", tt.start)
			for event, position := range c.positions {
				got, err := c.PassedEvent(context.WithoutCancel(t.Context()), v.PassedEventRequest_builder{Subscriber: "copy", Position: position}.Build())
				if want := !slices.Contains(tt.keeps, event); err != nil || got.GetPassed() != want {
					t.Errorf("PassedEvent of %s = %v, %v, want %v", event, got, err, want)
				}
			}
		})
	}
}

// A View loses one lane. Its workers go on with the other shard and leave the
// cleared one to the next registration.
func TestClearedGroupGoesOnWithItsOtherShard(t *testing.T) {
	c := openHaltCell(t)
	ctx := t.Context()
	id := c.register("list", viewContract(1), 0)
	c.clearLanes("list", 0)
	for i := range 4 {
		d, err := c.pull(-1, "list", id, 0)
		c.granted("the healthy shard", d, err)
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "list", GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
		d, err = c.pull(-1, "list", id, 0)
		c.superseded("with only the cleared shard left", d, err)
		if _, err := c.CommitDecision(ctx, decision(c.ids[1], "more"+strconv.Itoa(i), uint64(1+i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	if ps, err := c.SubscriberProgress(ctx, []string{"list"}); err != nil || !ps[0].Stopped || connect.CodeOf(ps[0].Err) != connect.CodeFailedPrecondition {
		t.Errorf("progress = %+v, %v", ps, err)
	}
	c.register("list", viewContract(1), 0)
	d, err := c.pull(0, "list", id, 0)
	c.granted("the cleared shard after the registration", d, err)
	if ps, err := c.SubscriberProgress(ctx, []string{"list"}); err != nil || ps[0].Stopped {
		t.Errorf("progress after the registration = %+v, %v", ps, err)
	}
}

// Without any lane, the start record alone tells who had the name.
func TestStartRecordOutlivesTheLanes(t *testing.T) {
	c := openHaltCell(t)
	c.register("list", viewContract(1), 0)
	c.register("mail", nil, 0)
	c.clearLanes("list", 0, 1)
	c.clearLanes("mail", 0, 1)
	_, err := c.start("mail", viewContract(1), 0)
	c.want("a View under the name of a Reactor", err, connect.CodeFailedPrecondition)
	_, err = c.start("list", nil, 0)
	c.want("a Reactor under the name of a View", err, connect.CodeFailedPrecondition)

	contract := cellstate.ContractKey("list")
	stored, err := c.client().GetState(t.Context(), v.GetStateRequest_builder{Keys: []string{contract}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	apply := func(change *v.StateChange) {
		t.Helper()
		if err := cellstate.Apply(t.Context(), c.client(), 0, change); err != nil {
			t.Fatal(err)
		}
	}
	apply(cellstate.Delete(contract, cellstate.Any))
	for _, group := range []*v.GroupContract{nil, viewContract(1), viewContract(2)} {
		_, err := c.start("list", group, 0)
		c.want("a start without the contract", err, connect.CodeDataLoss)
	}
	apply(v.StateChange_builder{Key: contract, Value: stored.GetEntries()[0].GetValue(), IfVersion: cellstate.Any}.Build())
	c.register("list", viewContract(1), 0)
	c.register("mail", nil, 0)

	// The record itself can be lost or damaged.
	set := func(raw []byte) {
		t.Helper()
		if _, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
			if key := c.key(0, "started", "mail"); raw == nil {
				tx.Clear(key)
			} else {
				tx.Set(key, raw)
			}
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	set(nil)
	c.clearLanes("mail", 0)
	_, err = c.pull(0, "mail", "", 0)
	c.want("a pull while the other lane tells of the start", err, connect.CodeFailedPrecondition)
	set([]byte("corrupt"))
	_, err = c.start("mail", nil, 0)
	c.want("a start with a damaged record", err, connect.CodeDataLoss)
	if err := c.Check(t.Context()); err != nil {
		t.Error("the Cell stopped:", err)
	}
	set(nil)
	c.register("mail", nil, 0)
	d, err := c.pull(0, "mail", "", 0)
	c.granted("after the start", d, err)
	c.clearLanes("mail", 0, 1)
	_, err = c.pull(0, "mail", "", 0)
	c.want("a pull once the start is recorded again", err, connect.CodeFailedPrecondition)
}
