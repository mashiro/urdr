//go:build denseprofile

package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func pairFixture(t *testing.T) (*gateway, *gateway, []string) {
	g, b := pair(t, 64)
	ids := profileIDs(g, 3, 'U')[1:]
	for _, id := range ids {
		if _, e := g.CommitDecision(t.Context(), decision(id, "once", 0, 2)); e != nil {
			t.Fatal(e)
		}
	}
	g.turns.Store("p", new(atomic.Uint64))
	return g, b, ids
}

func TestSubscriberPairLost(t *testing.T) {
	g, b, _ := pairFixture(t)
	ctx := t.Context()
	at := time.Now().UTC()
	g.now = func() time.Time { return at }
	b.now = g.now
	pull := func(n int) []*v.PullResponse {
		out, e := g.pullPair(ctx, "p", 2)
		if e != nil || len(out) != n {
			t.Fatal(e, len(out), n)
		}
		return out
	}
	first := pull(2)
	ack := func(ticket string, want bool) {
		_, e := b.Ack(ctx, v.AckRequest_builder{Subscriber: "p", GrantId: ticket}.Build())
		if (e == nil) != want {
			t.Fatal(ticket, e)
		}
	}
	var partial grant
	json.Unmarshal([]byte(first[0].GetGrantId()), &partial)
	partial.End--
	ack(string(encode(partial)), false)
	at = at.Add(lease - skew)
	ack(first[0].GetGrantId(), false)
	at = at.Add(2*skew - time.Nanosecond)
	pull(0)
	at = at.Add(time.Nanosecond)
	next := pull(2)
	for _, r := range first {
		ack(r.GetGrantId(), false)
	}
	for _, r := range next {
		var a grant
		json.Unmarshal([]byte(r.GetGrantId()), &a)
		if a.Generation != 2 || a.After != 0 || a.End != 2 {
			t.Fatal(a)
		}
		ack(r.GetGrantId(), true)
		ack(r.GetGrantId(), false)
	}
	pull(0)
}

func TestSubscriberPairConflict(t *testing.T) {
	g, b, _ := pairFixture(t)
	ctx := t.Context()
	cursor := new(atomic.Uint64)
	cursor.Store(1)
	b.turns.Store("p", cursor)
	i := &interleave{Transactor: g.db, beforeCommit: func() {
		p, e := b.Pull(ctx, v.PullRequest_builder{Subscriber: "p"}.Build())
		if e != nil || b.shard(p.GetRecords()[0].GetStreamId()) != 2 {
			t.Fatal(p, e)
		}
	}}
	g.db = i
	out, e := g.pullPair(ctx, "p", 2)
	if e != nil || i.attempts != 2 || len(out) != 1 || g.shard(out[0].GetRecords()[0].GetStreamId()) != 1 {
		t.Fatal(i.attempts, out, e)
	}
}

func TestSubscriberPairDamage(t *testing.T) {
	for _, kind := range []string{"history", "log", "overflow"} {
		t.Run(kind, func(t *testing.T) {
			g, b, ids := pairFixture(t)
			_, e := b.db.Transact(func(tx fdb.Transaction) (any, error) {
				switch kind {
				case "history":
					tx.Clear(b.key("history", ids[1], 1))
				case "log":
					tx.Clear(b.key("log", 2, 1))
				case "overflow":
					tx.Set(b.key("lane", "p", 2), encode(lane{Generation: math.MaxUint64}))
				}
				return nil, nil
			})
			if e != nil {
				t.Fatal(e)
			}
			if _, e = g.pullPair(t.Context(), "p", 2); e == nil {
				t.Fatal("accepted damage")
			}
			v, e := b.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return tx.Get(b.key("lane", "p", 1)).Get() })
			if e != nil || len(v.([]byte)) != 0 {
				t.Fatal("partial commit", e)
			}
		})
	}
}

func TestSubscriberPairStop(t *testing.T) {
	g, b := pair(t, 64)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	db := profileReports(t)
	p := &profileGateway{gateway: g, names: map[string]*subscription{"paired": {pending: map[string][]*v.ClusterRecord{}}}}
	s := httptest.NewServer(p.pairHandler())
	defer s.Close()
	tokens := map[string]string{}
	for _, id := range profileIDs(g, 3, 'U')[1:] {
		out, e := command(s.URL).Execute(ctx, item(id, "once", "sku"))
		if e != nil {
			t.Fatal(e)
		}
		tokens[id] = out.Token
	}
	run, stop := context.WithCancel(ctx)
	defer stop()
	app, _ := observer(s.URL, "paired", func(c context.Context, x batch) error {
		_, e := project(c, db, "paired", x)
		stop()
		return e
	})
	app.Run(newPairClient(run, s.URL, 2, &pollLog{}))
	s.Close()
	if ctx.Err() != nil || p.names["paired"].Delivered != 2 || p.names["paired"].Acks != 0 {
		t.Fatal(ctx.Err(), p.names)
	}
	b.now = func() time.Time { return time.Now().Add(lease + 2*skew) }
	other := httptest.NewServer(handler(b))
	defer other.Close()
	var dup atomic.Int32
	restart, r := observer(other.URL, "paired", func(c context.Context, x batch) error {
		n, e := project(c, db, "paired", x)
		dup.Add(int32(n))
		return e
	})
	again, done := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer done()
	wg.Go(func() { restart.Run(again) })
	for _, token := range tokens {
		if e := r.Await(ctx, token); e != nil {
			t.Fatal(e)
		}
	}
	done()
	wg.Wait()
	if dup.Load() != 1 {
		t.Fatal(dup.Load())
	}
	reconcile(t, b, db, tokens, map[string]*subscription{"paired": {}})
}

func TestSubscriberPairSerial(t *testing.T) {
	for _, slow := range []bool{false, true} {
		t.Run(map[bool]string{true: "slow", false: "failure"}[slow], func(t *testing.T) {
			g, _, _ := pairFixture(t)
			p := &profileGateway{gateway: g, names: map[string]*subscription{"p": {pending: map[string][]*v.ClusterRecord{}}}}
			s := httptest.NewServer(p.pairHandler())
			defer s.Close()
			c := newPairClient(t.Context(), s.URL, 2, &pollLog{})
			calls := 0
			err := c.PullPair("p", func(ctx context.Context, r *v.PullResponse) error {
				calls++
				if calls == 1 {
					if slow {
						c.now = func() time.Time { return time.Now().Add(lease) }
					}
					return errors.New("first failed")
				}
				_, e := g.Ack(ctx, v.AckRequest_builder{Subscriber: "p", GrantId: r.GetGrantId()}.Build())
				return e
			})
			if err == nil || calls != map[bool]int{false: 2, true: 1}[slow] {
				t.Fatal(err, calls)
			}
		})
	}
}

func TestSubscriberPairCold(t *testing.T) {
	g, _ := pair(t, 64)
	ids := profileIDs(g, 64, 'U')
	if readyPair(readyValue{pending: true}, readyValue{}) || readyPair(readyValue{}, readyValue{pending: true}) {
		t.Fatal("pending suffix")
	}
	for _, id := range []string{ids[1], ids[63]} {
		if _, e := g.CommitDecision(t.Context(), decision(id, "once", 0, 1)); e != nil {
			t.Fatal(e)
		}
	}
	g.turns.Store("p", new(atomic.Uint64))
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, e := g.pullPair(ctx, "p", 2); e == nil {
		t.Fatal("canceled")
	}
	for i := 0; i < 2; i++ {
		out, e := g.pullPair(t.Context(), "p", 2)
		if e != nil || len(out) == 0 {
			t.Fatal(e)
		}
		for _, r := range out {
			if r.GetRecords()[0].GetStreamId() == ids[63] {
				return
			}
		}
	}
	t.Fatal("cold starvation")
}

func TestSubscriberPairBudget(t *testing.T) {
	for _, test := range []struct {
		name              string
		count, size, want int
	}{
		{"exact", 16, 1, 2}, {"count", 17, 1, 1}, {"bytes", 10, 56000, 1}, {"large", 20, 56000, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			g, _ := pair(t, 64)
			g.turns.Store("p", new(atomic.Uint64))
			for _, id := range profileIDs(g, 3, 'U')[1:] {
				for i := 0; i < 2; i++ {
					r := decision(id, string(rune('a'+i)), uint64(i*(test.count/2)), test.count/2+i*(test.count%2))
					for _, event := range r.GetEvents() {
						event.SetData(make([]byte, test.size))
					}
					if _, e := g.CommitDecision(t.Context(), r); e != nil {
						t.Fatal(e)
					}
				}
			}
			out, e := g.pullPair(t.Context(), "p", 2)
			if e != nil || len(out) != test.want || len(out[0].GetRecords()) != test.count {
				t.Fatal(e, len(out))
			}
			if _, e := decodePair(frame(out), 2); e != nil {
				t.Fatal(e)
			}
		})
	}
}

func TestSubscriberPairLostAck(t *testing.T) {
	g, _, _ := pairFixture(t)
	p := &profileGateway{gateway: g, names: map[string]*subscription{"p": {pending: map[string][]*v.ClusterRecord{}}}}
	s := httptest.NewServer(p.pairHandler())
	defer s.Close()
	c := newPairClient(t.Context(), s.URL, 2, &pollLog{})
	calls := 0
	err := c.PullPair("p", func(ctx context.Context, r *v.PullResponse) error {
		calls++
		if _, e := wire(s.URL).Ack(ctx, v.AckRequest_builder{Subscriber: "p", GrantId: r.GetGrantId()}.Build()); e != nil {
			t.Fatal(e)
		}
		return errors.New("discarded ACK response")
	})
	if err != nil || calls != 2 {
		t.Fatal(calls, err)
	}
}

func TestSubscriberPairSmoke(t *testing.T) {
	t.Setenv("PAIR_MODE", "2")
	t.Setenv("WAKE_MODE", "0")
	t.Setenv("SUBSCRIBERS", "1")
	t.Setenv("EVENT_TRACE", "1")
	runArm(t, "a12803YF2", 128, 1, "YF2")
}
