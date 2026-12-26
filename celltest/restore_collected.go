package celltest

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/recovery"
)

// ExpiringStorage is a Storage whose Cells remove expired outcomes when a test
// asks for it. A copy that it restores is one too.
type ExpiringStorage interface {
	Storage
	// Expire lets the time of every outcome of an effect pass that has one, and has
	// the Cell remove what it can. It is false for a Cell that keeps them all, as one
	// without a retention does.
	Expire() bool
	// Lose takes the lanes of a subscriber out of the Cell. It is false if it cannot.
	Lose(subscriber string) bool
}

// RunRestoredCollection checks that RestoreWork puts nothing back for good that the
// Cell had removed, and nothing for too short a time. For each subtest, open must
// return a new and empty storage with the retention, or without one for 0.
func RunRestoredCollection(t *testing.T, open func(t *testing.T, retention time.Duration) ExpiringStorage) {
	t.Helper()
	for name, retention := range map[string]time.Duration{"without a retention": 0, "with a retention": 10 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			t.Run("registered", func(t *testing.T) { checkRestoredCollection(t, open(t, retention)) })
			for name, check := range map[string]func(*testing.T, ExpiringStorage){"former": checkRestoredFormer, "owner": checkRestoredOwner, "briefly": checkRestoredBriefly, "behind": checkRestoredBehind, "left out later": checkRestoredLeftOutLater, "cleared": checkRestoredCleared, "handed over": checkRestoredHandedOver, "deleted": checkRestoredDeleted} {
				t.Run(name, func(t *testing.T) { check(t, open(t, retention)) })
			}
			if retention == 0 {
				t.Run("kept", func(t *testing.T) { checkRestoredKept(t, open(t, retention)) })
			}
		})
	}
}

// collected is a storage under test with a ledger of its sends.
type collected struct {
	restored
	ledger recovery.WorkDirectory
	id     string
}

func newCollected(t *testing.T, s ExpiringStorage) *collected {
	t.Helper()
	c := &collected{restored: restored{s, t}, ledger: recovery.WorkDirectory(t.TempDir())}
	var err error
	if c.id, err = c.ledger.Identity(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *collected) must(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
}

// record puts a send and its decision into the ledger.
func (c *collected) record(source, name string, g *v.GroupContract, send *v.EffectSend) {
	c.t.Helper()
	for _, d := range []*v.Decision{nil, decided(send)} {
		c.must(c.ledger.RecordWork(c.t.Context(), recovery.ActionWork{Group: g, Ledger: c.id, Source: source, Subscriber: name, Contract: cellstate.ContractID(g), Key: cellstate.EffectKey(send),
			Effect: v.EffectRecord_builder{Send: send, Attempt: 1, Decision: d}.Build()}))
	}
}

// restore goes back to the backup, puts the whole ledger into it and resumes.
func (c *collected) restore(from func() Storage) {
	c.t.Helper()
	ctx := c.t.Context()
	c.Storage = from()
	db, epoch := c.recovery(), recovery.NewEpoch()
	c.must(db.Isolate(ctx, epoch))
	open, err := recovery.ReviewWork(ctx, db, c.ledger)
	c.must(err)
	for _, f := range open {
		if f.Gap != recovery.WorkUnregistered {
			c.t.Fatalf("finding %+v", f)
		}
		c.must(recovery.ReconcileWork(ctx, c.ledger, f, "ops", "case 1"))
	}
	c.must(recovery.RestoreWork(ctx, db, epoch, "op", c.ledger))
	report, err := db.Inspect(ctx)
	c.must(err)
	c.must(db.Resume(ctx, approve(report)))
}

// expire is long enough for the Cell to remove everything that it does not need.
func (c *collected) expire() (collects bool) {
	c.t.Helper()
	for range 3 {
		collects = c.Storage.(ExpiringStorage).Expire()
	}
	return collects
}

// want expects the record of the send and the note that no command is decided for
// its effect, or neither.
func (c *collected) want(when string, cell urdr.Cell, s *v.EffectSend, want bool) {
	c.t.Helper()
	if record := recordOf(c.t, cell, s); (record != nil) != want {
		c.t.Errorf("%s the record is %v, want one = %v", when, record, want)
	}
	r := cellatomic.SentEffect(s)
	out, err := cell.LookupDecision(c.t.Context(), v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "none", Command: "add", CommandId: r.GetCommandId(), Effect: r.GetEffect()}.Build())
	if noted := cellatomic.HasReason(err, cellatomic.EffectSentReason); noted != want || !want && (err != nil || out.HasOutcome()) {
		c.t.Errorf("%s a command for the effect finds %v, %v, want a note = %v", when, out, err, want)
	}
}

// checkRestoredCollection restores work for an event that is done, for one that
// waits, and for an Action that the backup does not know.
func checkRestoredCollection(t *testing.T, s ExpiringStorage) {
	c := newCollected(t, s)
	group := func(processingID string) *v.GroupContract {
		return v.GroupContract_builder{WorkLedger: c.id, Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: processingID}.Build(),
		}}.Build()
	}
	start := func(w *writer, name, processingID string) *sending {
		t.Helper()
		sub, err := w.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: group(processingID)}.Build())
		c.must(err)
		return &sending{name: name, contract: sub.GetContractId(), processingID: processingID}
	}
	w := c.open()
	source, epoch := w.PositionInfo().GetSource(), w.Epoch()
	pay := start(w, "payments", "pay")
	w.commit(writes{"done", 1})
	done := w.records("done")[0].GetPosition()
	pay.begin(t, w, done)
	r := effectRequestOf(pay.name, pay.grant, done, epoch, "pay")
	r.SetAfter(1)
	r.SetDecision(decided(pay.send))
	_, err := w.RecordEffect(t.Context(), r)
	c.must(err)
	_, err = w.Ack(t.Context(), v.AckRequest_builder{Subscriber: pay.name, GrantId: pay.grant}.Build())
	c.must(err)
	collects := c.expire()
	c.want("before the backup", w, pay.send, !collects)
	w.commit(writes{"waits", 1})
	waiting := w.records("waits")[0].GetPosition()
	backup := c.Backup(t) // The copy can end older connections.

	// The rest happened after the backup.
	c.record(source, "payments", group("pay"), pay.send)
	waits := effectRequestOf("payments", "grant", waiting, epoch, "pay").GetSend()
	c.record(source, "payments", group("pay"), waits)
	unknown := effectRequestOf("points", "grant", done, epoch, "points").GetSend()
	c.record(source, "points", group("points"), unknown)

	c.restore(backup)
	w = c.open()
	c.expire()
	c.want("after the restore, for a done event,", w, pay.send, !collects)
	c.want("after the restore, for a waiting event,", w, waits, true)
	c.want("after the restore, for an unknown Action,", w, unknown, true)

	w.resume("payments")
	late := start(w, "points", "points")
	w.resume("points")
	c.expire()
	c.want("for a waiting event of a known Action", w, waits, true)
	c.want("for a waiting event of a new Action", w, unknown, true)
	pay.send, late.send = waits, unknown
	pay.finish(t, w, decided(waits))
	// The other event has another place in the order on each Cell.
	for recordOf(t, w, unknown) != nil {
		d := late.pull(t, w)
		id := d.GetGrant().GetGrantId()
		if id == "" {
			break
		}
		for _, rec := range d.GetGrant().GetRecords() {
			if rec.GetPosition() != done {
				continue
			}
			out, err := w.RecordEffect(t.Context(), v.RecordEffectRequest_builder{Subscriber: "points", GrantId: id, SourceEpoch: w.Epoch(), Send: unknown}.Build())
			if err != nil || out.GetStarted() || !proto.Equal(out.GetRecord().GetDecision(), decided(unknown)) {
				t.Errorf("the new Action read %v, %v, want the decision", out, err)
			}
		}
		_, err := w.Ack(t.Context(), v.AckRequest_builder{Subscriber: "points", GrantId: id}.Build())
		c.must(err)
	}
	c.expire()
	c.want("after the event of a known Action", w, waits, !collects)
	c.want("after the event of a new Action", w, unknown, !collects)
}

// restoredOrders is a Cell whose Action "orders" has the handler "ship", which the
// Action "parcels" has at another time.
type restoredOrders struct {
	*collected
	*handoverCell
	with, without, parcels *v.GroupContract
	moves                  int
}

func newRestoredOrders(t *testing.T, s ExpiringStorage) *restoredOrders {
	t.Helper()
	c := newCollected(t, s)
	e := &restoredOrders{collected: c, with: action(1, on("mail", "placed"), on("ship", "paid")), without: action(2, on("mail", "placed")), parcels: action(1, on("ship", "paid"))}
	for _, g := range []*v.GroupContract{e.with, e.without, e.parcels} {
		g.SetWorkLedger(c.id)
	}
	e.reopen()
	e.extend(declare(orders()))
	e.must(e.start("orders", e.with))
	return e
}

func (e *restoredOrders) reopen() {
	e.handoverCell = &handoverCell{emissionCell: &emissionCell{Cell: e.open().Cell, t: e.collected.t}}
	e.read()
}

// pass has a group take every event without sending, and returns their positions.
func (e *restoredOrders) pass(name string, g *v.GroupContract) (at []string) {
	e.collected.t.Helper()
	for d := e.pull(name, g); d != nil; d = e.pull(name, g) {
		at = append(at, positions(d.GetGrant().GetRecords())...)
		e.must(e.ack(name, d))
	}
	return at
}

// change gives "orders" another contract, which can end its handler "ship".
func (e *restoredOrders) change(change *v.GroupChange, ends string) {
	e.collected.t.Helper()
	e.moves++
	var ended []*v.EndedProcessing
	if ends != "" {
		ended = append(ended, v.EndedProcessing_builder{Subscriber: ends, ProcessingId: "ship", StreamType: "order"}.Build())
	}
	op, err := e.beginMove(fmt.Sprint("move-", e.epoch, e.moves), declare(orders()), ended, change)
	e.must(err)
	e.finish(op)
}

func (e *restoredOrders) leaveOut() { e.change(replace("orders", e.without), "orders") }

func (e *restoredOrders) takeBack() {
	with := proto.CloneOf(e.with)
	with.SetRevision(3)
	e.change(replace("orders", with), "")
}

// sent puts a send of the group for the event into the ledger only.
func (e *restoredOrders) sent(name string, g *v.GroupContract, at string) *v.EffectSend {
	e.collected.t.Helper()
	send := effectRequestOf(name, "grant", at, e.epoch, "ship").GetSend()
	e.record(e.PositionInfo().GetSource(), name, g, send)
	return send
}

func (e *restoredOrders) back(from func() Storage) {
	e.collected.t.Helper()
	e.restore(from)
	e.reopen()
	for _, name := range []string{"orders", "parcels"} {
		if state, err := e.GetState(e.collected.t.Context(), v.GetStateRequest_builder{Subscriber: name}.Build()); err == nil && state.GetPaused() {
			(&writer{Cell: e.Cell, t: e.collected.t}).resume(name)
		}
	}
}

// comes registers "parcels" from the first event. It must find the decision, and the
// Cell must then forget it.
func (e *restoredOrders) comes(send *v.EffectSend) {
	e.collected.t.Helper()
	e.starts("parcels", e.parcels, send)
}

func (e *restoredOrders) starts(name string, g *v.GroupContract, send *v.EffectSend) {
	t := e.collected.t
	t.Helper()
	e.must(e.start(name, g))
	collects := e.expire()
	e.want("before the new Action has the event", e.Cell, send, true)
	found := false
	for d := e.pull(name, g); d != nil; d = e.pull(name, g) {
		for _, rec := range d.GetGrant().GetRecords() {
			if rec.GetPosition() != send.GetPosition() {
				continue
			}
			out, err := e.RecordEffect(t.Context(), v.RecordEffectRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), SourceEpoch: e.epoch, Send: send}.Build())
			if found = err == nil && !out.GetStarted() && proto.Equal(out.GetRecord().GetDecision(), decided(send)); !found {
				t.Errorf("the new Action read %v, %v, want the decision", out, err)
			}
		}
		e.must(e.ack(name, d))
	}
	if !found {
		t.Error("the new Action did not get the event")
	}
	e.expire()
	e.want("after the new Action", e.Cell, send, !collects)
}

// checkRestoredFormer restores a send of an Action that ended its handler before the
// backup, and one of the Action that took the handler over after it. In between, the
// first one comes back.
func checkRestoredFormer(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	e.place("b", 0, paid)
	at := e.pass("orders", e.with)
	e.leaveOut()
	backup := e.Backup(t)
	own, later := e.sent("orders", e.with, at[0]), e.sent("parcels", e.parcels, at[1])
	for range 2 { // A backup of the restored Cell has what waits.
		e.back(backup)
		collects := e.expire()
		e.want("of the former owner", e.Cell, own, !collects)
		e.want("of the later owner", e.Cell, later, true)
		backup = e.Backup(t)
		e.reopen()
	}
	e.takeBack()
	e.expire()
	e.want("with the former owner back", e.Cell, later, true)
	e.leaveOut()
	e.comes(later)
}

// checkRestoredOwner restores a send of an Action that took a handler over after the
// backup, from one that had passed the event without sending.
func checkRestoredOwner(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	at := e.pass("orders", e.with)
	backup := e.Backup(t)
	later := e.sent("parcels", e.parcels, at[0])
	e.back(backup)
	e.expire()
	e.want("with the former owner", e.Cell, later, true)
	e.leaveOut()
	e.expire()
	e.want("without an owner", e.Cell, later, true)
	e.comes(later)
}

// checkRestoredBriefly has the later owner come and go again before the Cell looks.
func checkRestoredBriefly(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	at := e.pass("orders", e.with)
	e.leaveOut()
	backup := e.Backup(t)
	later := e.sent("parcels", e.parcels, at[0])
	e.back(backup)
	e.must(e.start("parcels", e.parcels))
	e.change(replace("parcels", e.packing()), "parcels")
	e.expire()
	e.want("before the later owner has passed the event", e.Cell, later, true)
	e.pass("parcels", e.packing())
	collects := e.expire()
	e.want("after the later owner is gone too", e.Cell, later, !collects)
}

// packing is a contract of "parcels" without the handler.
func (e *restoredOrders) packing() *v.GroupContract {
	g := action(2, on("pack", "paid"))
	g.SetWorkLedger(e.id)
	return g
}

// checkRestoredBehind has the former owner, whose handler was left out before the
// backup, pass the event after the restore. It does not read the record.
func checkRestoredBehind(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	d := e.pull("orders", e.with)
	at := d.GetGrant().GetRecords()[0].GetPosition()
	e.must(e.ack("orders", d, v.ParkedEvent_builder{Position: at, Error: "no"}.Build()))
	e.leaveOut()
	backup := e.Backup(t)
	later := e.sent("parcels", e.parcels, at)
	e.back(backup)
	if got := e.pass("orders", e.without); !slices.Contains(got, at) {
		t.Fatalf("the former owner passed %v", got)
	}
	e.expire()
	e.want("after the former owner passed the event", e.Cell, later, true)
	e.comes(later)
}

// checkRestoredLeftOutLater leaves the handler of the owner out after the restore,
// before it gets the event.
func checkRestoredLeftOutLater(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	history, err := e.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: "a"}.Build())
	e.must(err)
	at := history.GetRecords()[0].GetPosition()
	backup := e.Backup(t)
	later := e.sent("parcels", e.parcels, at)
	e.back(backup)
	e.leaveOut()
	e.pass("orders", e.without)
	e.expire()
	e.want("after the owner passed the event", e.Cell, later, true)
	e.comes(later)
}

// checkRestoredCleared restores a send of an owner that has no lanes in the backup and
// starts from the beginning.
func checkRestoredCleared(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	at := e.pass("orders", e.with)
	loses := s.Lose("orders")
	backup := e.Backup(t)
	own := e.sent("orders", e.with, at[0])
	e.back(backup)
	collects := e.expire()
	e.want("of an owner without lanes", e.Cell, own, loses || !collects)
	if loses {
		e.starts("orders", e.with, own)
	}
}

// checkRestoredKept has the Action read the event again long after it was done with
// it. A Cell without a retention still has the decision then.
func checkRestoredKept(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	history, err := e.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: "a"}.Build())
	e.must(err)
	backup := e.Backup(t)
	own := e.sent("orders", e.with, history.GetRecords()[0].GetPosition())
	e.back(backup)
	e.pass("orders", e.with)
	e.expire()
	e.want("long after the event", e.Cell, own, true)
	if e.Storage.(ExpiringStorage).Lose("orders") {
		e.reopen()
		e.starts("orders", e.with, own)
	}
}

// checkRestoredHandedOver restores a send of an Action that handed its handler over
// to one that ended it, both before the backup.
func checkRestoredHandedOver(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	at := e.pass("orders", e.with)
	e.change(replace("orders", e.without, v.NewGroup_builder{Subscriber: "parcels", Contract: e.parcels}.Build()), "")
	e.change(replace("parcels", e.packing()), "parcels")
	backup := e.Backup(t)
	own := e.sent("orders", e.with, at[0])
	e.back(backup)
	e.want("before the first look", e.Cell, own, true)
	collects := e.expire()
	e.want("of an Action without the handler", e.Cell, own, !collects)
}

// checkRestoredDeleted deletes the stream of the event while its send waits for the
// Action.
func checkRestoredDeleted(t *testing.T, s ExpiringStorage) {
	e := newRestoredOrders(t, s)
	e.place("a", 0, paid)
	at := e.pass("orders", e.with)
	e.leaveOut()
	backup := e.Backup(t)
	later := e.sent("parcels", e.parcels, at[0])
	e.back(backup)
	_, err := e.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "a"}.Build())
	e.must(err)
	e.expire()
	e.must(e.start("parcels", e.parcels))
	e.pass("parcels", e.parcels)
	collects := e.expire()
	e.want("after the stream is gone", e.Cell, later, !collects)
}
