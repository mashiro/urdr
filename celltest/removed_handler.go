package celltest

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// ExpiringCell is a Cell that removes expired outcomes when a test asks for it.
type ExpiringCell struct {
	urdr.Cell
	// Expire lets the time of every outcome pass and has the Cell remove what it
	// can. It is nil for a Cell that keeps the outcomes of sends forever.
	Expire func()
	// Lose takes the lanes of a subscriber out of the Cell, whatever still waits on
	// them. It is nil with Expire.
	Lose func(subscriber string)
}

// RunRemovedHandler checks that a Cell keeps the outcome of a send while the
// release that made it can come back and handle the event again, also when its
// handler is gone in between. The record of a request to another application stays
// and goes with it. For each subtest, open must return a fresh Cell.
func RunRemovedHandler(t *testing.T, open func(*testing.T) ExpiringCell) {
	t.Helper()
	one := action(2, on("mail", "placed"))
	two := action(1, on("mail", "placed"), on("ship", "paid"))
	t.Run("without-a-decision", func(t *testing.T) { checkLostSend(t, open(t), two) })
	for name, check := range map[string]func(*removedHandler){
		"comes-back": func(e *removedHandler) {
			e.wantOutcome("without the handler", true)
			e.finish(e.mustMove("back", declare(orders()), replace("orders", two)))
			e.wantHandledAgain(two)
		},
		// Another Action can take the handler over from now on. It has passed the
		// event without handling it.
		"comes-back-from-another": func(e *removedHandler) {
			heir := action(1, on("ship", "paid"))
			_, err := e.StartSubscriber(e.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "parcels", Contract: heir, FromNow: new(true)}.Build())
			e.must(err)
			e.place("b", 0, paid)
			e.wantHandled("parcels", heir, map[string]string{"b": "1"})
			e.wantOutcome("with the handler elsewhere", true)
			e.giveUp("parcels", replace("parcels", action(2, on("pack", "paid"))))
			e.finish(e.mustMove("back", declare(orders()), replace("orders", two)))
			e.wantHandledAgain(two)
		},
		// The Action without the handler passes the event, so nothing sends again.
		"stays-away": func(e *removedHandler) {
			e.wantOutcome("without the handler", true)
			e.must(e.ack("orders", e.next("orders", one)))
			e.wantOutcome("after the event", false)
		},
	} {
		for _, request := range []bool{false, true} {
			kind := map[bool]string{false: "command", true: "request"}[request]
			t.Run(name+"/"+kind, func(t *testing.T) {
				c := open(t)
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				e := &removedHandler{handoverCell: &handoverCell{emissionCell: &emissionCell{Cell: c.Cell, t: t}}, expire: c.Expire}
				e.read()
				e.extend(declare(orders()))
				e.must(e.start("orders", two))
				e.place("a", 0, paid)
				d := e.pull("orders", two)
				at := d.GetGrant().GetRecords()[0].GetPosition()
				r := effectRequestOf("orders", d.GetGrant().GetGrantId(), at, e.epoch, "ship")
				e.sent, e.record, e.request = cellatomic.SentEffect(r.GetSend()), r.GetSend(), request
				if request {
					_, err := e.RecordEffect(t.Context(), r)
					e.must(err)
					r.SetAfter(1)
					r.SetDecision(decided(r.GetSend()))
					_, err = e.RecordEffect(t.Context(), r)
					e.must(err)
				} else {
					_, err := e.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{StreamType: "parcel", StreamId: "a", Command: "send", CommandId: e.sent.GetCommandId(),
						Rejection: []byte("no"), Effect: e.sent.GetEffect()}.Build())
					e.must(err)
				}
				e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: at, Error: "no"}.Build()))
				e.giveUp("orders", replace("orders", one))
				check(e)
			})
		}
	}
}

// checkLostSend keeps a request that nobody may take for decided, although no
// subscriber is left that asks for it.
func checkLostSend(t *testing.T, c ExpiringCell, g *v.GroupContract) {
	if c.Lose == nil {
		t.Skip("the Cell collects nothing")
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	e := &handoverCell{emissionCell: &emissionCell{Cell: c.Cell, t: t}}
	e.read()
	e.extend(declare(orders()))
	e.must(e.start("orders", g))
	e.place("a", 0, paid)
	grant := e.pull("orders", g).GetGrant()
	r := effectRequestOf("orders", grant.GetGrantId(), grant.GetRecords()[0].GetPosition(), e.epoch, "ship")
	_, err := e.RecordEffect(t.Context(), r)
	e.must(err)
	c.Lose("orders")
	for range 3 {
		c.Expire()
	}
	if kept := recordOf(t, e, r.GetSend()); !proto.Equal(kept.GetSend(), r.GetSend()) {
		t.Errorf("the record of a send without a decision is %v", kept)
	}
	sent := cellatomic.SentEffect(r.GetSend())
	if out, err := e.LookupDecision(t.Context(), v.LookupDecisionRequest_builder{StreamType: "parcel", StreamId: "a", Command: "send", CommandId: sent.GetCommandId(), Effect: sent.GetEffect()}.Build()); !cellatomic.HasReason(err, cellatomic.EffectSentReason) {
		t.Errorf("a command for the effect of an undecided send = %v, %v", out, err)
	}
}

// removedHandler has an Action whose handler sent a command or a request to another
// application, and waits to retry the event.
type removedHandler struct {
	*handoverCell
	sent *v.CommitDecisionRequest
	// record is the send of a request.
	record *v.EffectSend
	// request tells that the effect was a request to another application.
	request bool
	expire  func()
}

// giveUp has a release with other handlers take over, which ends the handler of a
// group.
func (e *removedHandler) giveUp(name string, changes ...*v.GroupChange) {
	e.t.Helper()
	op, err := e.beginMove("without-"+name, declare(orders()), []*v.EndedProcessing{v.EndedProcessing_builder{Subscriber: name, ProcessingId: "ship", StreamType: "order"}.Build()}, changes...)
	e.must(err)
	e.finish(op)
}

// wantOutcome lets the Cell look twice, because it removes nothing the first time.
func (e *removedHandler) wantOutcome(when string, want bool) {
	e.t.Helper()
	if e.expire == nil {
		want = true
	} else {
		e.expire()
		e.expire()
	}
	out, err := e.LookupDecision(e.t.Context(), v.LookupDecisionRequest_builder{StreamType: "parcel", StreamId: "a", Command: "send", CommandId: e.sent.GetCommandId(), Effect: e.sent.GetEffect()}.Build())
	if e.request && (recordOf(e.t, e, e.record) != nil) != want {
		e.t.Fatalf("the record of the send %s: want one = %v", when, want)
	}
	if e.request && want {
		if !cellatomic.HasReason(err, cellatomic.EffectSentReason) {
			e.t.Fatalf("a command for the sent effect %s = %v, %v", when, out, err)
		}
		return
	}
	if err != nil || out.HasOutcome() != want {
		e.t.Fatalf("the outcome of the send %s = %v, %v, want one = %v", when, out, err, want)
	}
}

// wantHandledAgain expects the event at the handler that is back.
func (e *removedHandler) wantHandledAgain(g *v.GroupContract) {
	e.t.Helper()
	d := e.next("orders", g)
	for d.GetGrant().GetRecords()[0].GetPosition() != e.sent.GetEffect().GetPosition() {
		e.must(e.ack("orders", d)) // An event of another stream.
		d = e.next("orders", g)
	}
	e.wantOutcome("at the next attempt", true)
	e.must(e.ack("orders", d))
	e.wantOutcome("after the event", false)
}
