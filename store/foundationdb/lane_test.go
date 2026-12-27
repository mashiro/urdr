package foundationdb

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// raw returns the stored lane of shard zero.
func (c *laneCell) raw(name string) []byte {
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

func (c *laneCell) begin(name string, r v.StartSubscriberRequest_builder) {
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
	for name, change := range map[string]func(c *copiedCell, fields map[string]any){
		"without a start":        func(_ *copiedCell, fields map[string]any) { delete(fields, "Start") },
		"with an earlier start":  func(c *copiedCell, fields map[string]any) { fields["Start"] = c.positions["a1"] },
		"without a parked count": func(_ *copiedCell, fields map[string]any) { delete(fields, "Parked") },
		"without a contract":     func(_ *copiedCell, fields map[string]any) { fields["ContractID"] = "other" },
		"paused":                 func(_ *copiedCell, fields map[string]any) { fields["Paused"] = true },
	} {
		t.Run(name, func(t *testing.T) {
			c := openCopiedCell(t)
			ctx := t.Context()
			c.set("copy", rewrite(t, c.raw("copy"), func(fields map[string]any) { change(c, fields) }))
			for event, token := range c.tokens {
				_, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "copy", Token: token}.Build())
				c.want("Passed of "+event, err, connect.CodeDataLoss)
				_, err = c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "copy", Position: c.positions[event]}.Build())
				c.want("PassedEvent of "+event, err, connect.CodeDataLoss)
			}
			_, err := c.pull(0, "copy", "", 0)
			c.want("a pull", err, connect.CodeDataLoss)
			_, err = c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "another", FromSubscriber: new("copy")}.Build())
			c.want("a copy", err, connect.CodeDataLoss)
			if ps, err := c.SubscriberProgress(ctx, []string{"copy"}); err != nil || !ps[0].Stopped {
				t.Errorf("progress = %+v, %v", ps, err)
			}
			// The other shard goes on.
			d, err := c.pull(1, "copy", "", 0)
			if err != nil || d.GetSuperseded() {
				t.Errorf("a pull of the healthy shard = %v, %v", d, err)
			}
		})
	}
}

// Every way to start or to wait leaves a sound lane.
func TestEveryStartLeavesASoundLane(t *testing.T) {
	c := openLaneCell(t)
	ctx := t.Context()
	yes := true
	domain := rand.Text()
	g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
	if err != nil {
		t.Fatal(err)
	}
	for name, cell := range map[string]*laneCell{"written": c, "empty": {gateway: g, t: t}} {
		t.Run(name, func(t *testing.T) {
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

// copiedCell has the events a1, a2 and b1 on shard zero. The group "source" has
// passed them and parked a2, and the group "copy" started from it.
type copiedCell struct {
	*laneCell
	positions, tokens map[string]string // By the name of the event.
}

func openCopiedCell(t *testing.T) *copiedCell {
	t.Helper()
	h := openLaneCell(t)
	c := &copiedCell{laneCell: h, positions: map[string]string{"a1": h.positions[0]}, tokens: map[string]string{"a1": h.tokens[0]}}
	write := func(event, id string, version uint64) {
		t.Helper()
		out, err := c.CommitDecision(t.Context(), decision(id, event, version, 1))
		if err != nil {
			t.Fatal(err)
		}
		c.tokens[event], c.positions[event] = out.GetToken(), tokens.End(t, out.GetToken())
	}
	write("a2", h.ids[0], 1)
	for i := 0; ; i++ {
		if id := "b" + strconv.Itoa(i); c.shard(store.StreamRef{Type: "cart", ID: id}) == 0 {
			write("b1", id, 0)
			break
		}
	}
	c.register("source", nil, 0)
	d, err := c.pull(0, "source", "", 0)
	if err != nil || len(d.GetGrant().GetRecords()) != 3 {
		t.Fatal(d, err)
	}
	failed := v.ParkedEvent_builder{Position: c.positions["a2"], Error: "down"}.Build()
	if _, err := c.Ack(t.Context(), v.AckRequest_builder{Subscriber: "source", GrantId: d.GetGrant().GetGrantId(), Park: []*v.ParkedEvent{failed}, MaxBackoffMillis: 1}.Build()); err != nil {
		t.Fatal(err)
	}
	c.begin("copy", v.StartSubscriberRequest_builder{FromSubscriber: new("source")})
	return c
}

// clearLanes loses the lanes of a subscriber, as damage does.
func (c *laneCell) clearLanes(name string, shards ...int) {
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

// The start record tells a subscriber that lost its lanes from one that never
// started. Nobody can choose another position for the first, and the second
// starts as usual.
func TestLostLanesAreDamage(t *testing.T) {
	yes := true
	for name, lost := range map[string][]int{"one lane": {0}, "all lanes": {0, 1}} {
		t.Run(name, func(t *testing.T) {
			c := openLaneCell(t)
			ctx := t.Context()
			id := c.register("list", viewContract(1), 0)
			c.register("mail", nil, 3)
			c.register("relay", nil, 0)
			if _, err := c.pull(0, "pulled", "", 0); err != nil {
				t.Fatal(err)
			}
			held, err := c.pull(0, "relay", "", 0)
			c.granted("a grant from before", held, err)
			subscribers := []struct {
				name     string
				contract *v.GroupContract
				id       string
				version  uint64
			}{{"list", viewContract(1), id, 0}, {"mail", nil, "", 3}, {"relay", nil, "", 0}, {"pulled", nil, "", 0}}
			for _, s := range subscribers {
				c.clearLanes(s.name, lost...)
			}
			for _, s := range subscribers {
				t.Run(s.name, func(t *testing.T) {
					for _, req := range []v.StartSubscriberRequest_builder{
						{Subscriber: s.name, Contract: s.contract, HandlerVersion: s.version},
						{Subscriber: s.name, Contract: s.contract, HandlerVersion: s.version, FromNow: &yes},
						{Subscriber: "copy of " + s.name, FromSubscriber: new(s.name)},
					} {
						_, err := c.StartSubscriber(ctx, req.Build())
						if s.contract == nil || !req.Build().HasFromSubscriber() {
							c.want("a start of "+req.Subscriber, err, connect.CodeDataLoss)
						}
					}
					_, err := c.pull(0, s.name, s.id, s.version)
					c.want("a pull of the lost lane", err, connect.CodeDataLoss)
					if len(lost) == 1 {
						d, err := c.pull(-1, s.name, s.id, s.version)
						c.granted("a pull of the other lane", d, err)
					}
					_, err = c.pull(-1, s.name, s.id, s.version)
					c.want("a pull of every lane", err, connect.CodeDataLoss)
					if ps, err := c.SubscriberProgress(ctx, []string{s.name}); err != nil || !ps[0].Stopped || connect.CodeOf(ps[0].Err) != connect.CodeDataLoss {
						t.Errorf("progress = %+v, %v", ps, err)
					}
				})
			}
			_, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "relay", GrantId: held.GetGrant().GetGrantId()}.Build())
			c.want("the grant from before", err, connect.CodeAborted)

			c.register("list again", viewContract(1), 0)
			d, err := c.pull(0, "list again", id, 0)
			c.granted("a new name", d, err)
			if ps, err := c.SubscriberProgress(ctx, []string{"list again"}); err != nil || ps[0].Stopped {
				t.Errorf("progress of a new name = %+v, %v", ps, err)
			}
		})
	}
}

// A start record that nobody can read, or that fits no lane, refuses the start.
func TestDamagedStartRecord(t *testing.T) {
	c := openLaneCell(t)
	c.register("mail", nil, 0)
	set := func(raw []byte) {
		t.Helper()
		if _, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
			tx.Set(c.key(0, "started", "mail"), raw)
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range []string{"corrupt", `{"ContractID":"another"}`} {
		set([]byte(raw))
		_, err := c.start("mail", nil, 0)
		c.want("a start with the record "+raw, err, connect.CodeDataLoss)
	}
}
