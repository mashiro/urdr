package foundationdb

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// rival runs action in every attempt of a transaction, after its reads and
// before its commit. A busy shard does the same by chance.
type rival struct {
	fdb.Transactor
	action    func(attempt int) error
	attempts  int
	committed int
}

func (db *rival) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	out, err := db.Transactor.Transact(func(tx fdb.Transaction) (any, error) {
		db.attempts++
		out, err := f(tx)
		if err == nil {
			err = db.action(db.attempts)
		}
		return out, err
	})
	if err == nil {
		db.committed++
	}
	return out, err
}

// lostReply repeats every transaction that committed, as the client library
// does after an unknown result.
type lostReply struct{ fdb.Transactor }

func (db lostReply) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	if out, err := db.Transactor.Transact(f); err != nil {
		return out, err
	}
	return db.Transactor.Transact(f)
}

// raceCell has a stream "gone" on its only shard. The subscriber "reader" has
// read it, and "mail" may miss it and has parked it.
type raceCell struct {
	*gateway
	t *testing.T
	// versions counts the events of each stream.
	versions map[string]uint64
	position string // Of the event of "gone".
	// stage is of the change that splits "index".
	stage *v.EmissionStage
}

func newRaceCell(t *testing.T) *raceCell {
	t.Helper()
	fdbtest.RequireClusters(t)
	name := rand.Text()
	g, err := openGateway("/tmp/4500.cluster", name, name, 1)
	if err != nil {
		t.Fatal(err)
	}
	c := &raceCell{gateway: g, t: t, versions: map[string]uint64{}}
	c.position = c.add("gone")
	if err := g.Audit(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.ack(c.pull("reader"))
	c.ack(c.pull("mail"), "gone")
	return c
}

// other is a process of its own on the same domain.
func (c *raceCell) other() *gateway {
	c.t.Helper()
	g, err := openGateway("/tmp/4500.cluster", c.domain, c.source, 1)
	if err != nil {
		c.t.Fatal(err)
	}
	return g
}

func (c *raceCell) add(id string) string {
	c.t.Helper()
	n := c.versions[id]
	out, err := c.CommitDecision(c.t.Context(), decision(id, fmt.Sprint(n), n, 1))
	if err != nil {
		c.t.Fatal(err)
	}
	c.versions[id]++
	return tokens.End(c.t, out.GetToken())
}

func (c *raceCell) pull(name string) *v.PullDeliveryResponse {
	c.t.Helper()
	d, err := c.PullDelivery(c.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, MaxParked: 4}.Build())
	if err != nil {
		c.t.Fatal(err)
	}
	return d
}

// ackRequest parks the first event of each stream named.
func ackRequest(name string, d *v.PullDeliveryResponse, park ...string) *v.AckRequest {
	r := v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), MaxBackoffMillis: 1}
	for _, rec := range d.GetGrant().GetRecords() {
		if i := slices.Index(park, rec.GetStreamId()); i >= 0 {
			park = slices.Delete(park, i, i+1)
			r.Park = append(r.Park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "no address"}.Build())
		}
	}
	return r.Build()
}

func (c *raceCell) ack(d *v.PullDeliveryResponse, park ...string) {
	c.t.Helper()
	name := "reader"
	if len(park) > 0 {
		name = "mail"
	}
	if _, err := c.Ack(c.t.Context(), ackRequest(name, d, park...)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *raceCell) lane(name string) lane {
	c.t.Helper()
	l, err := run(c.t.Context(), c.db.ReadTransact, func(tx fdb.ReadTransaction) (*lane, error) {
		l, err := readLane(tx.Get(c.key(0, "lane", name)).MustGet())
		return &l, err
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return *l
}

// index starts a subscriber that may miss the events. It gives up on the
// streams named at the first failure, so no retry brings it back to them.
func (c *raceCell) index(park ...string) {
	c.t.Helper()
	if _, err := c.StartSubscriber(c.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "index"}.Build()); err != nil {
		c.t.Fatal(err)
	}
	r := ackRequest("index", c.pull("index"), park...)
	r.SetMaxRetries(0)
	if _, err := c.Ack(c.t.Context(), r); err != nil {
		c.t.Fatal(err)
	}
}

// freezeIndex starts to split "letters" off the Action "index", which has parked
// "gone". The next step copies the parked stream.
func (c *raceCell) freezeIndex() error {
	c.t.Helper()
	ctx := c.t.Context()
	group := func(revision uint64, ids ...string) *v.GroupContract {
		g := v.GroupContract_builder{Revision: revision}.Build()
		for _, id := range ids {
			g.SetHandlers(append(g.GetHandlers(), v.GroupHandler_builder{ProcessingId: id, StreamType: "cart", EventUnion: "shop.v1.Event", Cases: []string{"added"}}.Build()))
		}
		return g
	}
	whole := group(1, "index", "letters")
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "index", Contract: whole}.Build()); err != nil {
		return err
	}
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "index", ContractId: cellstate.ContractID(whole), MaxParked: 4}.Build())
	if err != nil {
		return err
	}
	if _, err := c.Ack(ctx, ackRequest("index", d, "gone")); err != nil {
		return err
	}
	out, err := c.BeginEmissionChange(ctx, v.BeginEmissionChangeRequest_builder{
		SourceEpoch: c.log.Epoch(), OperationId: "split", Declared: &v.EmissionContract{},
		Groups: []*v.GroupChange{v.GroupChange_builder{
			Subscriber: "index", Contract: group(2, "index"),
			Split: []*v.NewGroup{v.NewGroup_builder{Subscriber: "letters", Contract: group(1, "letters")}.Build()},
		}.Build()},
	}.Build())
	if err != nil {
		return err
	}
	c.stage = v.EmissionStage_builder{SourceEpoch: c.log.Epoch(), OperationId: "split", Number: out.GetOperation().GetNumber()}.Build()
	for range 2 {
		if _, err := c.FreezeGroups(ctx, v.FreezeGroupsRequest_builder{Stage: c.stage}.Build()); err != nil {
			return err
		}
	}
	return nil
}

// rows counts the stored rows under a state key, with those of a long value.
func (c *raceCell) rows(key string) int {
	c.t.Helper()
	n, err := run(c.t.Context(), c.db.ReadTransact, func(tx fdb.ReadTransaction) (*int, error) {
		n := len(tx.GetRange(tupleChildren(c.key(0, "state", []byte(key))), fdb.RangeOptions{}).GetSliceOrPanic())
		if tx.Get(c.key(0, "state", key)).MustGet() != nil {
			n++
		}
		return &n, nil
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return *n
}

func goneRequest() *v.DeleteStreamRequest {
	return v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "gone", IgnoredSubscribers: []string{"mail", "index"}}.Build()
}

// gone expects that nothing of the stream is left for any subscriber and
// that they go on with the events of another stream.
func (c *raceCell) gone(others ...string) {
	c.t.Helper()
	ctx := c.t.Context()
	names := append([]string{"reader", "mail"}, others...)
	ps, err := c.SubscriberProgress(ctx, names)
	if err != nil {
		c.t.Fatal(err)
	}
	for _, p := range ps {
		if p.Parked != 0 {
			c.t.Errorf("%s has %d parked streams", p.Name, p.Parked)
		}
	}
	page, err := c.ScanState(ctx, v.ScanStateRequest_builder{Prefix: "failing/", Limit: 1}.Build())
	if err != nil || len(page.GetEntries()) != 0 {
		c.t.Errorf("parked entries = %v, %v", page, err)
	}
	last := c.add("live")
	for _, name := range names {
		handled := ""
		for range 3 { // A grant can still be out, or bring earlier events.
			d := c.pull(name)
			for _, rec := range d.GetGrant().GetRecords() {
				if rec.GetStreamId() == "gone" {
					c.t.Errorf("%s got a deleted event", name)
				}
				handled = rec.GetPosition()
			}
			if d.GetGrant().GetGrantId() == "" {
				continue
			}
			if _, err := c.Ack(ctx, ackRequest(name, d)); err != nil {
				c.t.Fatal(err)
			}
		}
		if handled != last {
			c.t.Errorf("%s stopped at %q, want %q", name, handled, last)
		}
		if l := c.lane(name); l.Parked != 0 || !l.RetryAt.IsZero() {
			c.t.Errorf("lane of %s = %+v, want no parked stream", name, l)
		}
	}
	if err := c.Audit(ctx); err != nil {
		c.t.Error(err)
	}
}

// Every attempt to delete meets a write to each lane of the shard, a new
// event, or a step. None of them may hold back the deletion. The delete-busy
// case of celltest puts load on a shard and can pass by chance without this.
func TestDeletionPassesBusyWorkers(t *testing.T) {
	for name, work := range map[string]func(*raceCell, *gateway, int) error{
		"grants": func(c *raceCell, g *gateway, _ int) error {
			for _, name := range []string{"reader", "mail"} {
				d, err := g.PullDelivery(c.t.Context(), v.PullDeliveryRequest_builder{Subscriber: name, MaxParked: 4}.Build())
				if err != nil {
					return err
				}
				if d.GetGrant().GetGrantId() == "" {
					continue
				}
				if _, err := g.Ack(c.t.Context(), ackRequest(name, d, "gone")); err != nil {
					return err
				}
			}
			return nil
		},
		"events": func(c *raceCell, g *gateway, _ int) error {
			n := c.versions["live"]
			_, err := g.CommitDecision(c.t.Context(), decision("live", fmt.Sprint(n), n, 1))
			c.versions["live"]++
			return err
		},
		"steps": func(c *raceCell, g *gateway, attempt int) error {
			key := cellstate.StepPrefix("reader", c.position) + fmt.Sprint(attempt)
			_, err := g.ApplyState(c.t.Context(), v.ApplyStateRequest_builder{Changes: []*v.StateChange{cellstate.Put(key, "x", 0)}}.Build())
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newRaceCell(t)
			// The steps are of another stream.
			c.position = c.add("live")
			g, busy := c.other(), c.other()
			db := &rival{Transactor: g.db, action: func(attempt int) error { return work(c, busy, attempt) }}
			g.db = db
			if _, err := g.DeleteStream(t.Context(), goneRequest()); err != nil {
				t.Fatalf("after %d attempts: %v", db.attempts, err)
			}
			// A worker that retries the stream itself meanwhile writes its failure. The next
			// time comes after a backoff, so it cannot go on like that.
			most := db.committed
			if name == "grants" {
				most++
			}
			if db.attempts > most {
				t.Errorf("%d attempts for %d transactions", db.attempts, db.committed)
			}
			time.Sleep(5 * time.Millisecond) // The retry of a stream that is gone comes due.
			c.gone()
		})
	}
}

// What another process commits between the check and the mark of a deletion
// must still count when it leaves a subscriber with unread events.
func TestDeletionChecksWhatChangesMeanwhile(t *testing.T) {
	start := func(name, from string) func(*raceCell, *gateway) error {
		return func(c *raceCell, g *gateway) error {
			r := v.StartSubscriberRequest_builder{Subscriber: name}
			if from != "" {
				r.FromSubscriber = &from
			}
			_, err := g.StartSubscriber(c.t.Context(), r.Build())
			return err
		}
	}
	for name, tc := range map[string]struct {
		before, meanwhile func(*raceCell, *gateway) error
		unread            string
	}{
		// The names come before, between and after those of the others.
		"a new first subscriber":  {meanwhile: start("a", ""), unread: "a"},
		"a new middle subscriber": {meanwhile: start("new", ""), unread: "new"},
		"a new last subscriber":   {meanwhile: start("z", ""), unread: "z"},
		"a copy of parked work":   {meanwhile: start("new", "mail"), unread: "new"},
		"a first start": {
			before: func(c *raceCell, g *gateway) error {
				_, err := g.PauseSubscriber(c.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "new", Paused: true}.Build())
				return err
			},
			meanwhile: start("new", ""), unread: "new",
		},
		"a new event": {
			meanwhile: func(c *raceCell, g *gateway) error {
				_, err := g.CommitDecision(c.t.Context(), decision("gone", "late", 1, 1))
				return err
			},
			unread: "reader",
		},
		"a page of a split": {
			before: func(c *raceCell, _ *gateway) error { return c.freezeIndex() },
			meanwhile: func(c *raceCell, g *gateway) error {
				_, err := g.MoveGroups(c.t.Context(), v.MoveGroupsRequest_builder{Stage: c.stage}.Build())
				return err
			},
			unread: "letters",
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newRaceCell(t)
			g, other := c.other(), c.other()
			if tc.before != nil {
				if err := tc.before(c, other); err != nil {
					t.Fatal(err)
				}
			}
			db := &rival{Transactor: g.db, action: func(attempt int) error {
				if attempt > 1 {
					return nil
				}
				return tc.meanwhile(c, other)
			}}
			g.db = db
			_, err := g.DeleteStream(t.Context(), goneRequest())
			want := fmt.Sprintf("subscriber %q has unread events", tc.unread)
			if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), want) {
				t.Fatalf("delete = %v after %d attempts, want %s", err, db.attempts, want)
			}
			h, err := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "gone"}.Build())
			if err != nil || h.GetThroughVersion() == 0 {
				t.Fatalf("a refused deletion hid the stream: %v, %v", h, err)
			}
			page, err := c.ScanState(t.Context(), v.ScanStateRequest_builder{Prefix: cellstate.ParkedRoot("mail"), Limit: 1}.Build())
			if err != nil || len(page.GetEntries()) != 1 {
				t.Fatalf("a refused deletion removed the failure: %v, %v", page, err)
			}
		})
	}
}

// A worker of a subscriber that may miss the events holds, takes or gives back
// a grant of the stream while the deletion commits.
func TestDeletionMeetsAGrantOfItsStream(t *testing.T) {
	remove := func(t *testing.T, g *gateway) error {
		_, err := g.DeleteStream(t.Context(), goneRequest())
		return err
	}
	retry := func(c *raceCell) *v.PullDeliveryResponse {
		c.t.Helper()
		for {
			if d := c.pull("mail"); d.GetGrant().GetGrantId() != "" {
				return d
			}
			time.Sleep(time.Millisecond)
		}
	}
	t.Run("parked again before the commit", func(t *testing.T) {
		c := newRaceCell(t)
		d := retry(c)
		g := c.other()
		g.db = &rival{Transactor: g.db, action: func(attempt int) error {
			if attempt == 1 {
				c.ack(d, "gone")
			}
			return nil
		}}
		if err := remove(t, g); err != nil {
			t.Fatal(err)
		}
		c.gone()
	})
	t.Run("parked first before the commit", func(t *testing.T) {
		c := newRaceCell(t)
		// This one has not come to the event when the deletion reads.
		if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "index"}.Build()); err != nil {
			t.Fatal(err)
		}
		g := c.other()
		g.db = &rival{Transactor: g.db, action: func(attempt int) error {
			if attempt > 1 {
				return nil
			}
			_, err := c.Ack(t.Context(), ackRequest("index", c.pull("index"), "gone"))
			return err
		}}
		if err := remove(t, g); err != nil {
			t.Fatal(err)
		}
		c.gone("index")
	})
	t.Run("held through the deletion", func(t *testing.T) {
		c := newRaceCell(t)
		d := retry(c)
		if err := remove(t, c.other()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.RenewGrant(t.Context(), v.RenewGrantRequest_builder{Subscriber: "mail", GrantId: d.GetGrant().GetGrantId()}.Build()); err != nil {
			t.Fatal("a held grant:", err)
		}
		c.ack(d, "gone")
		c.gone()
	})
	t.Run("parked first after the commit", func(t *testing.T) {
		c := newRaceCell(t)
		if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "index"}.Build()); err != nil {
			t.Fatal(err)
		}
		d, g, raw := c.pull("index"), c.other(), c.db
		db := &rival{Transactor: raw, action: func(attempt int) error {
			if attempt > 1 {
				return nil
			}
			// Its cleanup has not come to the event.
			_, err := g.beginDelete(t.Context(), cellatomic.Ref(goneRequest()), g.checkDelete(goneRequest()))
			return err
		}}
		c.db = db
		_, err := c.Ack(t.Context(), ackRequest("index", d, "gone"))
		c.db = raw
		if err != nil || db.attempts < 2 {
			t.Fatalf("%v after %d attempts, want a retry", err, db.attempts)
		}
		c.gone("index")
	})
	for name, call := range map[string]func(*raceCell) error{
		"granted after the commit": func(c *raceCell) error {
			d := c.pull("mail")
			if len(d.GetGrant().GetRecords()) != 0 {
				return fmt.Errorf("granted %v", d)
			}
			return nil
		},
		"parked after the commit": nil,
	} {
		t.Run(name, func(t *testing.T) {
			c := newRaceCell(t)
			g, raw := c.other(), c.db
			if call == nil {
				d := retry(c)
				call = func(c *raceCell) error { c.ack(d, "gone"); return nil }
			} else {
				time.Sleep(5 * time.Millisecond) // The retry comes due.
			}
			db := &rival{Transactor: raw, action: func(attempt int) error {
				if attempt > 1 {
					return nil
				}
				return remove(t, g)
			}}
			c.db = db
			err := call(c)
			c.db = raw
			if err != nil || db.attempts < 2 {
				t.Fatalf("%v after %d attempts, want a retry", err, db.attempts)
			}
			c.gone()
		})
	}
}

// An Action begins to send for an event of the stream, or is given the event,
// while its erasure is decided.
func TestErasuresMeetSends(t *testing.T) {
	const op = "forget"
	// action starts "index" and closes the stream.
	action := func(t *testing.T) (c *raceCell, pull func() *v.PullDeliveryResponse) {
		c = newRaceCell(t)
		group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{ProcessingId: "index", StreamType: "cart", EventUnion: "shop.v1.Event", Cases: []string{"added"}}.Build(),
		}}.Build()
		if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "index", Contract: group}.Build()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.BeginErasure(t.Context(), v.BeginErasureRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: op, StreamType: "cart", StreamId: "gone", IgnoredSubscribers: []string{"mail", "index"}}.Build()); err != nil {
			t.Fatal(err)
		}
		return c, func() *v.PullDeliveryResponse {
			d, err := c.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "index", ContractId: cellstate.ContractID(group), MaxParked: 4}.Build())
			if err != nil {
				t.Fatal(err)
			}
			return d
		}
	}
	send := func(c *raceCell, g *gateway, d *v.PullDeliveryResponse) error {
		s := v.EffectSend_builder{Position: c.position, ProcessingId: "index", Name: "charge", Destination: "shop", Procedure: "/shop/Pay", Request: []byte("request")}.Build()
		s.SetResend(v.Resend_builder{Source: "remote", Epoch: "one", CommandId: strings.TrimPrefix(cellstate.EffectKey(s), cellstate.EffectPrefix),
			Operation: "pay", TargetRules: "v1", InputDigest: make([]byte, 32)}.Build())
		_, err := g.RecordEffect(c.t.Context(), v.RecordEffectRequest_builder{Subscriber: "index", GrantId: d.GetGrant().GetGrantId(), SourceEpoch: c.log.Epoch(), Send: s}.Build())
		return err
	}
	decide := func(c *raceCell, g *gateway) error {
		_, err := g.DecideErasure(c.t.Context(), v.DecideErasureRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: op}.Build())
		return err
	}
	// during runs action once, in the given attempt of the transactions of g.
	during := func(g *gateway, attempt int, action func() error) *rival {
		db := &rival{Transactor: g.db, action: func(n int) error {
			if n != attempt {
				return nil
			}
			return action()
		}}
		g.db = db
		return db
	}
	t.Run("sent before the decision", func(t *testing.T) {
		c, pull := action(t)
		d, g, other := pull(), c.other(), c.other()
		// The first transaction only notes how far the events are closed.
		db := during(g, 2, func() error { return send(c, other, d) })
		if err := decide(c, g); !emission.IsDraining(err) || db.committed != 1 || db.attempts != 3 {
			t.Fatalf("want a send that is under way, got %v after %d attempts", err, db.attempts)
		}
	})
	t.Run("sent before a deletion", func(t *testing.T) {
		c, pull := action(t)
		d, g, other := pull(), c.other(), c.other()
		if _, err := c.AbortErasure(t.Context(), v.AbortErasureRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: op}.Build()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ReleaseErasure(t.Context(), v.ReleaseErasureRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: op}.Build()); err != nil {
			t.Fatal(err)
		}
		sent := false
		db := &rival{Transactor: g.db, action: func(int) error {
			if sent {
				return nil
			}
			sent = true
			return send(c, other, d)
		}}
		g.db = db
		if _, err := g.DeleteStream(t.Context(), goneRequest()); connect.CodeOf(err) != connect.CodeFailedPrecondition || db.committed != 0 || db.attempts != 2 {
			t.Fatalf("want a send that is under way, got %v after %d attempts", err, db.attempts)
		}
	})
	t.Run("sent after the decision", func(t *testing.T) {
		c, pull := action(t)
		d, g, other := pull(), c.other(), c.other()
		during(g, 1, func() error { return decide(c, other) })
		if err := send(c, g, d); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal("want a refused send, got", err)
		}
	})
	t.Run("granted after the decision", func(t *testing.T) {
		c, pull := action(t)
		g, raw := c.other(), c.db
		db := during(c.gateway, 1, func() error { return decide(c, g) })
		d := pull()
		c.db = raw
		if len(d.GetGrant().GetRecords()) != 0 || db.attempts < 2 {
			t.Fatalf("granted %v after %d attempts", d, db.attempts)
		}
		if _, err := c.FinishErasure(t.Context(), v.FinishErasureRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: op}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := c.Audit(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// Each transaction of a deletion can commit without its reply, and the process
// can stop after any of them.
func TestDeletionGoesOnAfterAnUnknownResult(t *testing.T) {
	t.Run("repeated", func(t *testing.T) {
		c := newRaceCell(t)
		g := c.other()
		g.db = lostReply{g.db}
		if _, err := g.DeleteStream(t.Context(), goneRequest()); err != nil {
			t.Fatal(err)
		}
		c.gone()
	})
	t.Run("interrupted", func(t *testing.T) {
		c := newRaceCell(t)
		ctx, cancel := context.WithCancel(t.Context())
		g := c.other()
		g.db = &rival{Transactor: g.db, action: func(int) error { cancel(); return nil }}
		if _, err := g.DeleteStream(ctx, goneRequest()); err == nil {
			t.Fatal("the deletion went on without its caller")
		}
		if _, err := c.CommitDecision(t.Context(), decision("gone", "late", 1, 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal("the mark is missing:", err)
		}
		c.gone()
		// Another deletion on the shard finishes it first.
		if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "live"}.Build()); err != nil {
			t.Fatal(err)
		}
		d, err := run(t.Context(), c.db.ReadTransact, func(tx fdb.ReadTransaction) (*deletion, error) { return c.pendingDelete(tx, 0) })
		if err != nil || d != nil {
			t.Fatalf("unfinished deletion = %+v, %v", d, err)
		}
		if err := c.Audit(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// A worker can record a step of an event until it notices the deletion, or after
// its lease ran out. It may fail or stop then, and never clean up. No such step
// may be left once the deletion returned.
func TestDeletionLeavesNoStep(t *testing.T) {
	put := func(c *raceCell, g *gateway, name, position, step string) {
		c.t.Helper()
		key := cellstate.StepPrefix(name, position) + step
		value := strings.Repeat("x", 2*maxValue) // It takes several rows.
		if _, err := g.ApplyState(c.t.Context(), v.ApplyStateRequest_builder{Changes: []*v.StateChange{cellstate.Put(key, value, 0)}}.Build()); err != nil {
			c.t.Fatal(err)
		}
	}
	// only expects the steps of the event at position, and no rows of others.
	only := func(c *raceCell, position string, want int) {
		c.t.Helper()
		page, err := c.ScanState(c.t.Context(), v.ScanStateRequest_builder{Prefix: "step/", Limit: 1000}.Build())
		if err != nil {
			c.t.Fatal(err)
		}
		for _, e := range page.GetEntries() {
			if cellstate.StepPosition(e.GetKey()) != position {
				c.t.Errorf("step %s is left", e.GetKey())
			}
		}
		if n := len(page.GetEntries()); n != want {
			c.t.Errorf("%d steps are left, want %d", n, want)
		}
		if err := c.Audit(c.t.Context()); err != nil {
			c.t.Error(err)
		}
	}
	t.Run("during the deletion", func(t *testing.T) {
		c := newRaceCell(t)
		live := c.add("live")
		// The cleanup needs more than one page.
		for i := range deletePage + 1 {
			key := cellstate.StepPrefix("mail", live) + fmt.Sprintf("%03d", i)
			if err := cellstate.Apply(t.Context(), c.client(), 0, cellstate.Put(key, "x", 0)); err != nil {
				t.Fatal(err)
			}
		}
		g, other := c.other(), c.other()
		db := &rival{Transactor: g.db}
		steps := 0
		db.action = func(attempt int) error {
			// The names come before and after the steps of the page.
			for _, name := range []string{"a", "mail", "z"} {
				put(c, other, name, c.position, fmt.Sprint(attempt))
				steps++
			}
			return nil
		}
		g.db = db
		if _, err := g.DeleteStream(t.Context(), goneRequest()); err != nil {
			t.Fatal(err)
		}
		if db.attempts != db.committed || db.committed < 4 {
			t.Errorf("%d attempts for %d transactions, want no conflict and several pages", db.attempts, db.committed)
		}
		only(c, live, deletePage+1)
		put(c, other, "mail", c.position, "late")
		only(c, live, deletePage+1)
		for i := range steps/3 + 1 {
			for _, name := range []string{"a", "mail", "z"} {
				if n := c.rows(cellstate.StepPrefix(name, c.position) + fmt.Sprint(i)); n != 0 {
					t.Errorf("step %d of %s keeps %d rows", i, name, n)
				}
			}
		}
	})
	t.Run("written across the deletion", func(t *testing.T) {
		c := newRaceCell(t)
		g, writer := c.other(), c.other()
		db := &rival{Transactor: writer.db, action: func(attempt int) error {
			if attempt > 1 {
				return nil
			}
			_, err := g.DeleteStream(t.Context(), goneRequest())
			return err
		}}
		writer.db = db
		put(c, writer, "mail", c.position, "sent")
		if db.attempts < 2 {
			t.Errorf("%d attempts, want a retry", db.attempts)
		}
		only(c, "", 0)
	})
}

// A restore refuses every transaction of an old process, also one that has read
// everything before it. A process of the new epoch finishes the deletion.
func TestARestoreStopsADeletion(t *testing.T) {
	put := func(c *raceCell, g *gateway, value string) error {
		key := cellstate.StepPrefix("mail", c.position) + "sent"
		return cellstate.Apply(c.t.Context(), g.client(), 0, cellstate.Put(key, value, cellstate.Any))
	}
	step := func(c *raceCell, g *gateway) int {
		c.t.Helper()
		out, err := g.ScanState(c.t.Context(), v.ScanStateRequest_builder{Prefix: "step/", Limit: 10}.Build())
		if err != nil {
			c.t.Fatal(err)
		}
		return len(out.GetEntries())
	}
	storage := func(c *raceCell) fdbStorage {
		return fdbStorage{t: c.t, file: baseCluster, domain: c.domain, shards: 1, copies: new(int), epochs: recovery.EpochDirectory(c.t.TempDir())}
	}
	for stage, name := range []string{"check", "events", "steps"} {
		t.Run(name, func(t *testing.T) {
			c := newRaceCell(t)
			if err := put(c, c.gateway, "kept"); err != nil {
				t.Fatal(err)
			}
			g := c.other()
			db := &rival{Transactor: g.db}
			db.action = func(int) error {
				if db.committed == stage && db.attempts == stage+1 {
					storage(c).restart(t)
				}
				return nil
			}
			g.db = db
			if _, err := g.DeleteStream(t.Context(), goneRequest()); !cellatomic.IsRestored(err) || db.committed != stage {
				t.Fatalf("deletion = %v after %d transactions, want a refusal after %d", err, db.committed, stage)
			}
			next := storage(c).gateway(t)
			if n := step(c, next); n != 1 {
				t.Fatalf("%d steps, want the refused deletion to leave 1", n)
			}
			if err := next.Audit(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := next.DeleteStream(t.Context(), goneRequest()); err != nil {
				t.Fatal(err)
			}
			if err := put(c, c.gateway, "stale"); !cellatomic.IsRestored(err) {
				t.Error("a step of the old process:", err)
			}
			if err := put(c, next, "late"); err != nil {
				t.Error(err)
			}
			if n := step(c, next); n != 0 {
				t.Errorf("%d steps are left", n)
			}
			if err := next.Audit(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	t.Run("a step", func(t *testing.T) {
		c := newRaceCell(t)
		g := c.other()
		db := &rival{Transactor: g.db, action: func(attempt int) error {
			if attempt == 1 {
				storage(c).restart(t)
			}
			return nil
		}}
		g.db = db
		if err := put(c, g, "sent"); !cellatomic.IsRestored(err) || db.committed != 0 {
			t.Errorf("a step across the restore: %v, %d transactions", err, db.committed)
		}
		if n := step(c, storage(c).gateway(t)); n != 0 {
			t.Errorf("%d steps, want none", n)
		}
	})
}

// The deletion leaves the lane counting a stream that it removed. Nothing may
// take that number for the real one, for as long as it stays.
func TestDeletionLeavesTheCountHigh(t *testing.T) {
	for name, tc := range map[string]struct {
		correct func(*raceCell)
		room    uint32
	}{
		"until a new event": {func(c *raceCell) { c.add("live") }, 3},
		// It retries the other stream, which has a room of its own.
		"until a resume": {func(c *raceCell) {
			for _, paused := range []bool{true, false} {
				if _, err := c.PauseSubscriber(c.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "index", Paused: paused}.Build()); err != nil {
					c.t.Fatal(err)
				}
			}
		}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			c := newRaceCell(t)
			ctx := t.Context()
			stuck := c.add("stuck")
			c.index("gone", "stuck")
			if _, err := c.DeleteStream(ctx, goneRequest()); err != nil {
				t.Fatal(err)
			}
			for range 5 {
				if d := c.pull("index"); d.GetGrant().GetGrantId() != "" {
					t.Fatalf("granted %v without a new event or a retry", d)
				}
			}
			if l := c.lane("index"); l.Parked != 2 {
				t.Fatalf("the lane counts %d, and this test needs one too many", l.Parked)
			}
			ps, err := c.SubscriberProgress(ctx, []string{"index"})
			if err != nil || ps[0].Parked != 1 || ps[0].Behind != 1 {
				t.Errorf("progress = %+v, %v, want one parked stream with one event", ps, err)
			}
			list, err := cellstate.ListParked(ctx, c.client(), v.ListParkedRequest_builder{Subscriber: "index", Limit: 9}.Build())
			if err != nil || len(list.GetStreams()) != 1 {
				t.Errorf("parked streams = %v, %v, want one", list, err)
			}
			for position, want := range map[string]bool{c.position: true, stuck: false} {
				out, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "index", Position: position}.Build())
				if err != nil || out.GetPassed() != want {
					t.Errorf("passed %s = %v, %v, want %v", position, out.GetPassed(), err, want)
				}
			}
			from := "index"
			if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "copy", FromSubscriber: &from}.Build()); err != nil {
				t.Fatal(err)
			}
			if l := c.lane("copy"); l.Parked != 1 {
				t.Errorf("a copy counts %d parked streams, want 1", l.Parked)
			}
			tc.correct(c)
			if d := c.pull("index"); len(d.GetGrant().GetRecords()) != 1 || d.GetParkRoom() != tc.room {
				t.Errorf("grant = %v, want one event and room for %d parked streams", d, tc.room)
			}
			if l := c.lane("index"); l.Parked != 1 {
				t.Errorf("the lane counts %d after a grant, want 1", l.Parked)
			}
		})
	}
}

// An acknowledgement that takes the next events in its transaction corrects the
// count like a pull.
func TestDeletionCountIsCorrectedByAnAcknowledgement(t *testing.T) {
	c := newRaceCell(t)
	c.index("gone")
	c.add("live")
	d := c.pull("index")
	if _, err := c.DeleteStream(t.Context(), goneRequest()); err != nil {
		t.Fatal(err)
	}
	c.add("live")
	next, err := c.gateway.ack(t.Context(), ackRequest("index", d), true)
	if err != nil || len(next.GetRecords()) != 1 {
		t.Fatalf("next grant = %v, %v, want one event", next, err)
	}
	if l := c.lane("index"); l.Parked != 0 {
		t.Errorf("the lane counts %d parked streams, want none", l.Parked)
	}
}

// A failure with a long error takes several rows.
func TestDeletionRemovesALongFailure(t *testing.T) {
	c := newRaceCell(t)
	if _, err := c.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "index"}.Build()); err != nil {
		t.Fatal(err)
	}
	r := ackRequest("index", c.pull("index"), "gone")
	r.GetPark()[0].SetError(strings.Repeat("x", 2*maxValue))
	if _, err := c.Ack(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	key := cellstate.ParkedKey("index", store.StreamRef{Type: "cart", ID: "gone"})
	if n := c.rows(key); n < 3 {
		t.Fatalf("the failure has %d rows, and this test needs several", n)
	}
	if _, err := c.DeleteStream(t.Context(), goneRequest()); err != nil {
		t.Fatal(err)
	}
	if n := c.rows(key); n != 0 {
		t.Errorf("%d rows of the failure are left", n)
	}
	c.gone("index")
}

// An operator clears the lane of a subscriber that has read the stream, and it
// starts again before the deletion commits. That equals a deletion before both,
// so it may succeed. The new start then gets nothing of the stream.
func TestDeletionBesideAClearedLane(t *testing.T) {
	c := newRaceCell(t)
	g, other := c.other(), c.other()
	g.db = &rival{Transactor: g.db, action: func(attempt int) error {
		if attempt > 1 {
			return nil
		}
		if _, err := other.db.Transact(func(tx fdb.Transaction) (any, error) {
			tx.Clear(other.key(0, "lane", "reader"))
			return nil, nil
		}); err != nil {
			return err
		}
		_, err := other.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "reader"}.Build())
		return err
	}}
	if _, err := g.DeleteStream(t.Context(), goneRequest()); err != nil {
		t.Fatal(err)
	}
	c.gone()
}
