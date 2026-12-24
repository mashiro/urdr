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
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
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
		l, err := run(ctx, c.db.ReadTransact, func(tx fdb.ReadTransaction) (*lane, error) {
			l, err := readLane(tx.Get(c.key(0, "lane", name)).MustGet())
			return &l, err
		})
		if err != nil || l.Parked != 0 || !l.RetryAt.IsZero() {
			c.t.Errorf("lane of %s = %+v, %v, want no parked stream", name, l, err)
		}
	}
	if err := c.Audit(ctx); err != nil {
		c.t.Error(err)
	}
}

// Every attempt to delete meets a write to each lane of the shard, a new
// event, or a step. None of them may hold back the deletion.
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
			if db.attempts != db.committed {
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
			_, err := g.beginDelete(t.Context(), goneRequest())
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
