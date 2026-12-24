package foundationdb

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/testutil/permit"
	"github.com/mashiro/urdr/internal/testutil/tokens"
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

func (c *mailCell) contract(conversion string, required ...*v.RequiredProcessing) *v.EmissionContract {
	return v.EmissionContract_builder{Required: required, Types: []*v.EmissionType{v.EmissionType_builder{StreamType: "cart", EventUnion: "shop.v1.Event",
		Conversion: conversion, Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build()}}.Build()
}

func (c *mailCell) extend(declared *v.EmissionContract) {
	c.t.Helper()
	_, err := c.ExtendEmission(c.t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: c.tokens.Epoch(), Declared: declared}.Build())
	c.must(err)
}

func (c *mailCell) begin(declared *v.EmissionContract) error {
	out, err := c.BeginEmissionChange(c.t.Context(), v.BeginEmissionChangeRequest_builder{SourceEpoch: c.tokens.Epoch(), OperationId: "op", Declared: declared}.Build())
	if err == nil {
		c.stage = v.EmissionStage_builder{SourceEpoch: c.tokens.Epoch(), OperationId: "op", Number: out.GetOperation().GetNumber()}.Build()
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

func (c *mailCell) laneKey() fdb.Key {
	return c.key(c.shard(store.StreamRef{Type: "cart", ID: "a"}), "lane", "mail")
}

// The subscriber of a change goes on with other events. That changes its lanes
// all the time, and none of it makes the change wait again.
func TestChangeGoesOnBesideDelivery(t *testing.T) {
	t.Run("activate", func(t *testing.T) {
		c := openMailCell(t)
		c.closed(true)
		c.mid.attempts, c.mid.run = 0, func() { c.note(nil) }
		if err := c.activate(); err != nil || c.mid.attempts != 1 {
			t.Fatalf("%d attempts, %v", c.mid.attempts, err)
		}
	})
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
		}, connect.CodeFailedPrecondition},
		{"an event is parked", func(c *mailCell) {
			c.note(func(events []*v.ClusterRecord, r *v.AckRequest) {
				r.SetPark([]*v.ParkedEvent{v.ParkedEvent_builder{Position: events[0].GetPosition(), Error: "no"}.Build()})
			})
		}, connect.CodeFailedPrecondition},
		{"the Cell halts", func(c *mailCell) { c.must(c.other.halt()) }, connect.CodeDataLoss},
		{"the Cell is restored", func(c *mailCell) {
			c.raw(func(tx fdb.Transaction) { c.other.adoptEpoch(tx, "restored") })
		}, connect.CodeUnavailable},
		{"another process aborts", func(c *mailCell) {
			_, err := c.other.AbortEmission(ctx, v.AbortEmissionRequest_builder{Stage: c.stage}.Build())
			c.must(err)
		}, connect.CodeFailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openMailCell(t)
			c.closed(true)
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
		{"parked", func(events []*v.ClusterRecord, r *v.AckRequest) {
			r.SetPark([]*v.ParkedEvent{v.ParkedEvent_builder{Position: events[0].GetPosition(), Error: "no"}.Build()})
		}},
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
