package main

import (
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

type commitCounter struct {
	fdb.Transactor
	calls, attempts atomic.Int32
}

func (c *commitCounter) Transact(fn func(fdb.Transaction) (any, error)) (any, error) {
	c.calls.Add(1)
	return c.Transactor.Transact(func(tx fdb.Transaction) (any, error) {
		c.attempts.Add(1)
		return fn(tx)
	})
}

func TestShardWriter(t *testing.T) {
	a, b := pair(t, store.DefaultShards)
	// Force an old-style race between unrelated carts before checking the routed path.
	var odd string
	ids := make([]string, 0, 25)
	for i := 0; len(ids) < cap(ids); i++ {
		id := fmt.Sprintf("cart-%d", i)
		if a.shard(id) == 0 {
			ids = append(ids, id)
		} else if a.shard(id)%2 == 1 {
			odd = id
		}
	}
	unavailable := ids[len(ids)-1]
	ids = ids[:len(ids)-1]
	ctx := t.Context()
	db := a.db
	race := &interleave{Transactor: db, beforeCommit: func() {
		if _, err := b.CommitDecision(ctx, decision(ids[1], "race", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}}
	a.db = race
	if _, err := a.CommitDecision(ctx, decision(ids[0], "race", 0, 1)); err != nil || race.attempts != 2 {
		t.Fatal(err, race.attempts)
	}
	a.db = db
	var servers [2]*httptest.Server
	var counts [2]*commitCounter
	for i, g := range []*gateway{a, b} {
		counts[i] = &commitCounter{Transactor: g.db}
		g.db = counts[i]
		g.writes = newBatcher(g, maxBatchWidth)
		g.writes.slot = i
		t.Cleanup(g.writes.close)
		srv := httptest.NewServer(handler(g))
		t.Cleanup(srv.Close)
		servers[i] = srv
	}
	if _, err := b.CommitDecision(ctx, decision(ids[2], "other", 0, 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition || counts[1].calls.Load() != 0 {
		t.Fatal("wrong gateway admitted write", err)
	}
	route := cartWriter(servers[0].URL + "," + servers[1].URL)
	var wg sync.WaitGroup
	for _, id := range ids[2:] {
		wg.Go(func() {
			out, err := route(id).Execute(ctx, item(id, "once", "sku"))
			if err != nil || out.Version != 1 || out.Token == "" {
				t.Errorf("append %s: %v", id, err)
				return
			}
			again, err := route(id).Execute(ctx, item(id, "once", "sku"))
			if err != nil || again.Token != out.Token {
				t.Errorf("replay %s: %v", id, err)
			}
		})
	}
	wg.Wait()
	if counts[0].calls.Load() == 0 || counts[1].calls.Load() != 0 || counts[0].calls.Load() != counts[0].attempts.Load() {
		t.Fatal("unexpected routing or retry", counts[0].calls.Load(), counts[0].attempts.Load(), counts[1].calls.Load())
	}
	p, err := b.Pull(ctx, v.PullRequest_builder{Subscriber: "reader"}.Build())
	if err != nil || len(p.GetRecords()) != len(ids) {
		t.Fatal("prefix", p, err)
	}
	for i, r := range p.GetRecords() {
		if r.GetPosition() != a.position(0, uint64(i+1)) {
			t.Fatal("gap", i, r)
		}
	}
	if _, err = a.Ack(ctx, v.AckRequest_builder{Subscriber: "reader", GrantId: p.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	servers[0].Close()
	if _, err := route(unavailable).Execute(ctx, item(unavailable, "once", "sku")); err == nil {
		t.Fatal("write succeeded after losing the assigned gateway")
	}
	if _, err := route(odd).Execute(ctx, item(odd, "once", "sku")); err != nil {
		t.Fatal(err)
	}
	if counts[1].calls.Load() == 0 {
		t.Fatal("second gateway idle")
	}
}
