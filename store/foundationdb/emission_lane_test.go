package foundationdb

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/testutil/permit"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// mailCell has the subscriber "mail", which handles the carts that a change of
// the contract closes, and notes that no contract governs.
type mailCell struct {
	*emissionCell
	owner *v.RequiredProcessing
	stage *v.EmissionStage
	next  *v.EmissionContract
	notes int
	saved []byte
}

func mailGroup(revision uint64) *v.GroupContract {
	handler := func(typ string) *v.GroupHandler {
		return v.GroupHandler_builder{ProcessingId: "mail-" + typ, StreamType: typ, EventUnion: "shop.v1.Event", Cases: []string{"added"}}.Build()
	}
	return v.GroupContract_builder{Revision: revision, Handlers: []*v.GroupHandler{handler("cart"), handler("note")}}.Build()
}

func openMailCell(t *testing.T) *mailCell {
	t.Helper()
	c := &mailCell{emissionCell: openEmissionCell(t)}
	c.must(c.Audit(t.Context()))
	c.must(c.start(mailGroup(1)))
	c.owner = v.RequiredProcessing_builder{Subscriber: "mail", ContractId: cellstate.ContractID(mailGroup(1)),
		ProcessingId: "mail-cart", StreamType: "cart", Cases: []string{"added"}}.Build()
	return c
}

func (c *mailCell) start(group *v.GroupContract) error {
	// A group with another contract starts behind the cut.
	_, err := c.other.StartSubscriber(c.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "mail", Contract: group, FromNow: new(group.GetRevision() > 1)}.Build())
	return err
}

func (c *mailCell) pause(paused bool) {
	c.t.Helper()
	_, err := c.other.PauseSubscriber(c.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "mail", Paused: paused, Actor: "test"}.Build())
	c.must(err)
}

// save keeps the marker of the subscriber as a backup does.
func (c *mailCell) save() {
	c.raw(func(tx fdb.Transaction) {
		c.saved = tx.Get(c.key(0, "state", cellstate.GenerationKey("mail"))).MustGet()
	})
}

func (c *mailCell) contract(conversion string, required ...*v.RequiredProcessing) *v.EmissionContract {
	return v.EmissionContract_builder{Required: required, Types: []*v.EmissionType{v.EmissionType_builder{StreamType: "cart", EventUnion: "shop.v1.Event",
		Conversion: conversion, Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build()}}.Build()
}

func (c *mailCell) extend(declared *v.EmissionContract) {
	c.t.Helper()
	_, err := c.ExtendEmission(c.t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: c.log.Epoch(), Declared: declared}.Build())
	c.must(err)
}

func (c *mailCell) begin(declared *v.EmissionContract) error {
	out, err := c.BeginEmissionChange(c.t.Context(), v.BeginEmissionChangeRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: "op", Declared: declared}.Build())
	if err == nil {
		c.stage = v.EmissionStage_builder{SourceEpoch: c.log.Epoch(), OperationId: "op", Number: out.GetOperation().GetNumber()}.Build()
	}
	return err
}

// store appends an event that the subscriber handles, on the shard of a stream.
func (c *mailCell) store(typ, id string, version uint64) string {
	c.t.Helper()
	d := decision(id, fmt.Sprint(typ, version), version, 1)
	d.SetStreamType(typ)
	d.GetEvents()[0].SetData([]byte{1<<3 | 2, 0})
	permit.Follow(c.t, c.other.client(), d)
	out, err := c.other.CommitDecision(c.t.Context(), d)
	c.must(err)
	return tokens.End(c.t, out.GetToken())
}

// settle takes the next grant and ends it with what answer makes of it.
func (c *mailCell) settle(answer func(events []*v.ClusterRecord, r *v.AckRequest)) bool {
	c.t.Helper()
	out, err := c.other.PullDelivery(c.t.Context(), v.PullDeliveryRequest_builder{Subscriber: "mail", ContractId: c.owner.GetContractId()}.Build())
	c.must(err)
	if out.GetGrant().GetGrantId() == "" {
		return false
	}
	ack := v.AckRequest_builder{Subscriber: "mail", GrantId: out.GetGrant().GetGrantId()}.Build()
	if answer != nil {
		answer(out.GetGrant().GetRecords(), ack)
	}
	_, err = c.other.Ack(c.t.Context(), ack)
	c.must(err)
	return true
}

func (c *mailCell) drain() {
	c.t.Helper()
	for c.settle(nil) {
	}
}

// note stores a note on the shard of the cart, and has the subscriber handle it.
func (c *mailCell) note(answer func([]*v.ClusterRecord, *v.AckRequest)) {
	c.t.Helper()
	for i := 0; ; i++ {
		c.notes++
		id := fmt.Sprint("note", c.notes)
		if c.shard(store.StreamRef{Type: "note", ID: id}) == c.shard(store.StreamRef{Type: "cart", ID: "a"}) {
			c.store("note", id, 0)
			break
		}
	}
	if !c.settle(answer) {
		c.t.Fatal("no grant for the note")
	}
}

// closed begins a change of the carts, whose one event the subscriber has.
func (c *mailCell) closed(handled bool) {
	c.t.Helper()
	c.extend(c.contract("", c.owner))
	c.store("cart", "a", 0)
	if handled {
		c.drain()
	}
	c.next = c.contract("v2", c.owner)
	c.must(c.begin(c.next))
}

func (c *mailCell) activate() error {
	_, err := c.ActivateEmission(c.t.Context(), v.ActivateEmissionRequest_builder{Stage: c.stage}.Build())
	return err
}

// raw changes what is stored without the Cell, as an operator or damage does.
func (c *mailCell) raw(change func(tx fdb.Transaction)) {
	c.t.Helper()
	_, err := c.other.db.Transact(func(tx fdb.Transaction) (any, error) { change(tx); return nil, nil })
	c.must(err)
}

// park sets the event aside and never retries it.
func park(events []*v.ClusterRecord, r *v.AckRequest) {
	r.SetPark([]*v.ParkedEvent{v.ParkedEvent_builder{Position: events[0].GetPosition(), Error: "no"}.Build()})
	r.SetMaxRetries(0)
}

// forget removes the entry of a parked stream and leaves the lane counting it.
func (c *mailCell) forget(ref store.StreamRef) {
	c.t.Helper()
	c.raw(func(tx fdb.Transaction) {
		key := c.key(c.shard(ref), "state", cellstate.ParkedKey("mail", ref))
		if tx.Get(key).MustGet() == nil {
			c.t.Errorf("%v is not parked", ref)
		}
		tx.Clear(key)
	})
}

// overcounted has the lane count a stream that is no longer parked.
func (c *mailCell) overcounted() {
	c.t.Helper()
	c.note(park)
	c.forget(store.StreamRef{Type: "note", ID: fmt.Sprint("note", c.notes)})
	c.counts(1)
}

// counts checks how many parked streams the lane has, whether they are there
// or not.
func (c *mailCell) counts(want int) {
	c.t.Helper()
	c.raw(func(tx fdb.Transaction) {
		if l, err := readLane(tx.Get(c.laneKey()).MustGet()); err != nil || l.Parked != want {
			c.t.Errorf("the lane counts %d parked streams, want %d (%v)", l.Parked, want, err)
		}
	})
}

func (c *mailCell) laneKey() fdb.Key {
	return c.key(c.shard(store.StreamRef{Type: "cart", ID: "a"}), "lane", "mail")
}

// The subscriber of a change goes on with other events. That changes its lanes
// all the time, and none of it makes the change wait again.
func TestChangeGoesOnBesideDelivery(t *testing.T) {
	for _, over := range []bool{false, true} {
		t.Run(fmt.Sprint("activate/overcounted ", over), func(t *testing.T) {
			c := openMailCell(t)
			c.closed(true)
			if over {
				c.overcounted()
			}
			c.mid.attempts, c.mid.run = 0, func() { c.note(nil) }
			if err := c.activate(); err != nil || c.mid.attempts != 1 {
				t.Fatalf("%d attempts, %v", c.mid.attempts, err)
			}
		})
	}
	for _, governed := range []bool{true, false} {
		t.Run(fmt.Sprint("begin/governed ", governed), func(t *testing.T) {
			c := openMailCell(t)
			if governed {
				c.extend(c.contract(""))
			}
			c.store("cart", "a", 0)
			c.drain()
			var always func()
			always = func() {
				c.note(nil)
				if c.mid.attempts < 10 {
					c.mid.run = always
				}
			}
			c.mid.attempts, c.mid.run = 0, always
			err := c.begin(c.contract("", c.owner))
			if err != nil || c.mid.attempts != 3 { // Store the contract, close, find the cut.
				t.Fatalf("%d attempts, %v", c.mid.attempts, err)
			}
		})
	}
}

// Whatever takes away a condition of the change between its reads and its
// commit has to keep it from committing.
func TestChangeConflictsWithWhatItReliesOn(t *testing.T) {
	ctx := t.Context()
	corrupt := func(c *mailCell) { c.raw(func(tx fdb.Transaction) { tx.Set(c.laneKey(), []byte("corrupt")) }) }
	halt := func(c *mailCell) {
		corrupt(c)
		c.must(c.other.Audit(ctx))
	}
	clearAll := func(c *mailCell) {
		c.raw(func(tx fdb.Transaction) {
			for j := range c.shards {
				tx.Clear(c.key(j, "lane", "mail"))
			}
		})
	}
	for _, tc := range []struct {
		name string
		do   func(*mailCell)
		want connect.Code // Of the next attempt.
	}{
		{"an audit halts a lane", halt, connect.CodeDataLoss},
		{"a halted lane is cleared", func(c *mailCell) {
			halt(c)
			c.raw(func(tx fdb.Transaction) { tx.Clear(c.laneKey()) })
		}, connect.CodeFailedPrecondition},
		{"the subscriber starts again", func(c *mailCell) { clearAll(c); c.must(c.start(mailGroup(1))) }, connect.CodeFailedPrecondition},
		{"the subscriber starts with another contract", func(c *mailCell) {
			clearAll(c)
			c.raw(func(tx fdb.Transaction) {
				tx.Clear(c.key(0, "started", "mail"))
				tx.Clear(c.key(0, "state", cellstate.ContractKey("mail")))
				tx.ClearRange(tupleChildren(c.key(0, "processor")))
			})
			c.must(c.start(mailGroup(2)))
		}, connect.CodeFailedPrecondition},
		{"the contract of the group is lost", func(c *mailCell) {
			c.raw(func(tx fdb.Transaction) { tx.Clear(c.key(0, "state", cellstate.ContractKey("mail"))) })
		}, connect.CodeDataLoss},
		{"an event is parked", func(c *mailCell) { c.note(park) }, connect.CodeFailedPrecondition},
		{"the Cell halts", func(c *mailCell) { c.must(c.other.halt()) }, connect.CodeDataLoss},
		{"the Cell is restored", func(c *mailCell) {
			storage, err := OpenDomainRecovery(ctx, baseCluster, c.domain, c.source, c.shards, recovery.EpochDirectory(t.TempDir()))
			c.must(err)
			defer func() { c.must(storage.Close()) }()
			c.must(storage.Isolate(ctx, recovery.NewEpoch()))
		}, connect.CodeFailedPrecondition},
		{"another process aborts", func(c *mailCell) {
			_, err := c.other.AbortEmission(ctx, v.AbortEmissionRequest_builder{Stage: c.stage}.Build())
			c.must(err)
		}, connect.CodeFailedPrecondition},
	} {
		for _, over := range []bool{false, true} {
			t.Run(fmt.Sprint(tc.name, "/overcounted ", over), func(t *testing.T) {
				c := openMailCell(t)
				c.closed(true)
				if over {
					c.overcounted()
				}
				before := ""
				c.mid.attempts, c.mid.run = 0, func() {
					tc.do(c)
					before = c.state()
				}
				if err := c.activate(); connect.CodeOf(err) != tc.want || c.mid.attempts != 2 {
					t.Errorf("%d attempts, %v, want %v on the second", c.mid.attempts, err, tc.want)
				}
				if c.state() != before {
					t.Error("the change left something behind")
				}
			})
		}
	}
	// Beginning a change that makes processing required relies on its group.
	t.Run("begin", func(t *testing.T) {
		c := openMailCell(t)
		c.extend(c.contract(""))
		c.store("cart", "a", 0)
		c.drain()
		c.mid.run = func() { // After the contract is stored.
			c.mid.run = func() { halt(c) }
		}
		if err := c.begin(c.contract("", c.owner)); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(err)
		}
		out, err := c.other.ReadEmission(ctx, &v.ReadEmissionRequest{})
		if err != nil || out.GetState().GetOperationId() != "" {
			t.Fatal(out.GetState(), err)
		}
	})
}

// An operator can put back a marker from another time than the healthy lanes,
// for example from before a resume. A lane that starts again takes its state
// from the marker, and nothing can tell that the others have another one. One
// pause and one resume give all of them, and the marker, the same state again.
func TestPausingAfterARepairAlignsTheLanes(t *testing.T) {
	type state struct {
		paused  bool
		version uint64
		lanes   uint64 // The generation.
	}
	for name, change := range map[string]func(c *mailCell){
		"an older marker":                 func(c *mailCell) { c.pause(true); c.save(); c.pause(false) },
		"the marker of the healthy lanes": func(c *mailCell) { c.pause(true); c.pause(false); c.save() },
	} {
		t.Run(name, func(t *testing.T) {
			c := openMailCell(t)
			c.extend(c.contract("", c.owner))
			at := c.store("cart", "a", 0)
			c.drain()
			change(c)
			key := c.key(0, "state", cellstate.GenerationKey("mail"))
			lost := (c.shard(store.StreamRef{Type: "cart", ID: "a"}) + 1) % c.shards
			c.raw(func(tx fdb.Transaction) {
				tx.Set(key, []byte("corrupt"))
				tx.Set(c.key(lost, "lane", "mail"), []byte("corrupt"))
			})
			c.must(c.other.Audit(t.Context()))
			c.raw(func(tx fdb.Transaction) {
				tx.Set(key, c.saved)
				tx.Clear(c.key(lost, "lane", "mail"))
			})
			c.must(c.start(mailGroup(1)))
			states := func() (all []state, marker state) {
				c.raw(func(tx fdb.Transaction) {
					all = nil
					for j := range c.shards {
						l, err := readLane(tx.Get(c.key(j, "lane", "mail")).MustGet())
						if err != nil || l.Halted {
							t.Fatalf("shard %d: %+v, %v", j, l, err)
						}
						all = append(all, state{l.Paused, l.HandlerVersion, l.Epoch})
					}
				})
				out, err := c.other.GetState(t.Context(), v.GetStateRequest_builder{Subscriber: "mail"}.Build())
				c.must(err)
				return all, state{out.GetPaused(), out.GetHandlerVersion(), out.GetGeneration()}
			}
			before, _ := states()
			if mixed := before[0] != before[1]; mixed != (name == "an older marker") {
				t.Fatalf("the lanes are %+v after the repair", before)
			}
			c.pause(true)
			c.pause(false)
			after, marker := states()
			if after[0] != after[1] || after[0] != marker || marker.paused || marker.lanes <= max(before[0].lanes, before[1].lanes) {
				t.Errorf("the lanes are %+v and the marker is %+v, want one state in a later generation than %+v", after, marker, before)
			}
			// The healthy lane keeps its position, and all of them run.
			next := c.store("cart", "a", 1)
			for _, position := range []string{at, next} {
				out, err := c.other.PassedEvent(t.Context(), v.PassedEventRequest_builder{Subscriber: "mail", Position: position}.Build())
				if err != nil || out.GetPassed() != (position == at) {
					t.Errorf("handled = %v, %v before the next delivery", out, err)
				}
			}
			c.drain()
			if out, err := c.other.PassedEvent(t.Context(), v.PassedEventRequest_builder{Subscriber: "mail", Position: next}.Build()); err != nil || !out.GetPassed() {
				t.Errorf("the lanes do not go on: %v, %v", out, err)
			}
		})
	}
}

// What is open at or before the cut keeps the change waiting, also when the
// subscriber gets on with later events.
func TestChangeWaitsForItsCut(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func([]*v.ClusterRecord, *v.AckRequest)
	}{
		{"not delivered", nil},
		{"blocked", func(events []*v.ClusterRecord, r *v.AckRequest) {
			r.SetBlocked(v.ParkedEvent_builder{Position: events[0].GetPosition(), Error: "no"}.Build())
		}},
		{"parked", park},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openMailCell(t)
			c.closed(false)
			if tc.answer != nil && !c.settle(tc.answer) {
				t.Fatal("no grant for the cart")
			}
			before := c.state()
			if err := c.activate(); !emission.IsDraining(err) {
				t.Error(err)
			}
			if c.state() != before {
				t.Error("the change left something behind")
			}
		})
	}
}

// A lane can count more parked streams than there are. The change looks for
// them, because nothing corrects the count while no event arrives.
func TestChangeLooksForParkedStreams(t *testing.T) {
	cart := store.StreamRef{Type: "cart", ID: "a"}
	idle := func(c *mailCell, count int) {
		c.t.Helper()
		if c.settle(nil) {
			c.t.Error("a grant without a new event")
		}
		c.counts(count)
	}
	t.Run("one is left", func(t *testing.T) {
		c := openMailCell(t)
		c.closed(false)
		c.settle(park)
		c.note(park)
		idle(c, 2)
		if err := c.activate(); !emission.IsDraining(err) {
			t.Error(err)
		}
		c.forget(cart)
		idle(c, 2)
		before := c.state()
		if err := c.activate(); !emission.IsDraining(err) {
			t.Error(err)
		}
		if c.state() != before {
			t.Error("the change left something behind")
		}
		c.forget(store.StreamRef{Type: "note", ID: fmt.Sprint("note", c.notes)})
		idle(c, 2)
		c.must(c.activate())
	})
	t.Run("the stream is deleted", func(t *testing.T) {
		c := openMailCell(t)
		c.closed(false)
		c.settle(park)
		if err := c.activate(); !emission.IsDraining(err) {
			t.Error(err)
		}
		_, err := c.other.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "a", IgnoredSubscribers: []string{"mail"}}.Build())
		c.must(err)
		if c.settle(nil) {
			t.Error("a grant for a deleted stream")
		}
		c.must(c.activate())
	})
}

// A damaged record of the subscriber stops the change, also on a shard without
// events. The error has to name every damaged record and no healthy one:
// clearing a healthy lane loses its position.
func TestChangeNamesTheDamagedRecord(t *testing.T) {
	const (
		contract = `the contract of subscriber "mail"`
		marker   = `the state entry "generation/mail" of subscriber "mail"`
		start    = `the start record of subscriber "mail"`
		both     = `the contract and the start record of subscriber "mail"`
		lane     = `the lane of subscriber "mail" on shard `
	)
	corrupt := []byte("corrupt")
	another := []byte(`{"ContractID":"another"}`)
	for _, tc := range []struct {
		name string
		// What replaces a record. Nothing clears it, and nil leaves it alone.
		contract, marker, start, lane []byte
		says                          []string
	}{
		{"start record", nil, nil, corrupt, nil, []string{start}},
		{"start record of another", nil, nil, another, nil, []string{start}},
		{"lane without events", nil, nil, nil, corrupt, []string{lane}},
		{"start record and lane", nil, nil, corrupt, corrupt, []string{start, lane}},
		{"contract envelope", corrupt, nil, nil, nil, []string{contract}},
		{"contract missing", []byte{}, nil, nil, nil, []string{contract}},
		{"marker", nil, corrupt, nil, nil, []string{marker}},
		{"all", corrupt, corrupt, corrupt, corrupt, []string{marker, contract, start, lane}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openMailCell(t)
			c.closed(true)
			shard := (c.shard(store.StreamRef{Type: "cart", ID: "a"}) + 1) % c.shards
			records := []struct {
				key     fdb.Key
				damaged []byte
			}{
				{c.key(0, "state", cellstate.ContractKey("mail")), tc.contract},
				{c.key(0, "state", cellstate.GenerationKey("mail")), tc.marker},
				{c.key(0, "started", "mail"), tc.start},
				{c.key(shard, "lane", "mail"), tc.lane},
			}
			healthy := make([][]byte, len(records))
			var position []byte
			c.raw(func(tx fdb.Transaction) {
				position = tx.Get(c.laneKey()).MustGet()
				for i, r := range records {
					healthy[i] = tx.Get(r.key).MustGet()
					switch {
					case r.damaged == nil:
					case len(r.damaged) == 0:
						tx.Clear(r.key)
					default:
						tx.Set(r.key, r.damaged)
					}
				}
			})
			c.must(c.other.Audit(t.Context()))
			err := c.activate()
			if connect.CodeOf(err) != connect.CodeDataLoss {
				t.Fatal(err)
			}
			_, reason, found := strings.Cut(err.Error(), "or abort the change: ")
			if !found || !strings.HasSuffix(reason, " is damaged") && !strings.HasSuffix(reason, " or use a new name") && !strings.HasSuffix(reason, " is healthy") {
				t.Errorf("%v: does not end with the reason", err)
			}
			for _, text := range []string{marker, contract, start, both, lane} {
				if want := slices.Contains(tc.says, text); strings.Contains(reason, text) != want {
					t.Errorf("%q: names %s = %v, want %v", reason, text, !want, want)
				}
			}
			if tc.lane != nil && !strings.Contains(reason, fmt.Sprint(lane, shard, " is damaged")) {
				t.Errorf("%q does not name shard %d", reason, shard)
			}

			// The recovery in docs/OPERATIONS.md keeps the healthy lanes.
			c.raw(func(tx fdb.Transaction) {
				for i, r := range records {
					switch isLane, isStart := i == 3, i == 2; {
					case r.damaged == nil:
					case isLane, isStart && tc.lane == nil, healthy[i] == nil:
						tx.Clear(r.key)
					default:
						tx.Set(r.key, healthy[i])
					}
				}
			})
			c.must(c.start(mailGroup(1)))
			c.raw(func(tx fdb.Transaction) {
				if !bytes.Equal(tx.Get(c.laneKey()).MustGet(), position) || !bytes.Equal(tx.Get(records[2].key).MustGet(), healthy[2]) {
					t.Error("the recovery changed the healthy lane or did not bring the start record back")
				}
			})
			c.must(c.activate())
		})
	}
}

// Whether the lane or the counter is wrong is for the audit to find out. The
// error must not send anybody to clear the lane, which is healthy here.
func TestChangeNamesTheEventCounter(t *testing.T) {
	c := openMailCell(t)
	c.closed(true)
	counter := c.key(c.shard(store.StreamRef{Type: "cart", ID: "a"}), "counter")
	var healthy []byte
	c.raw(func(tx fdb.Transaction) {
		healthy = tx.Get(counter).MustGet()
		tx.Set(counter, []byte("corrupt"))
	})
	err := c.activate()
	if connect.CodeOf(err) != connect.CodeDataLoss || !strings.Contains(err.Error(), `the lane of subscriber "mail" on shard `) || !strings.HasSuffix(err.Error(), "does not fit the event counter of the shard") ||
		!strings.Contains(err.Error(), "run the audit before you repair anything") || strings.Contains(err.Error(), "repair only") {
		t.Fatal(err)
	}
	c.raw(func(tx fdb.Transaction) { tx.Set(counter, healthy) })
	c.must(c.activate())
}
