package foundationdb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
)

type pollCounter struct {
	fdb.Transactor
	n atomic.Int64
}

func (c *pollCounter) ReadTransact(f func(fdb.ReadTransaction) (any, error)) (any, error) {
	c.n.Add(1)
	return c.Transactor.ReadTransact(f)
}

func (c *pollCounter) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	c.n.Add(1)
	return c.Transactor.Transact(f)
}

func TestIdleWorkerPolls(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	domain := rand.Text()
	open := func() (*gateway, *pollCounter) {
		g, err := openCart("/tmp/4500.cluster", domain, domain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = g.Close() })
		count := &pollCounter{Transactor: g.db}
		g.db = count
		return g, count
	}
	first, reads := open()
	other, peer := open()
	poll := func(g *gateway, id string) int {
		got, err := g.ScanState(ctx, v.ScanStateRequest_builder{Poller: id, Prefix: g.dueQueue(), Limit: 100}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return len(got.GetEntries())
	}
	key := first.dueQueue() + "00000000000000000001/one"
	// Adding an earlier deadline must wake an idle peer early.
	later := fmt.Sprintf("%s%020d/two", first.dueQueue(), time.Now().Add(time.Hour).UnixMicro())
	if err := other.applyPollTest(ctx, cellstate.Put(later, 1, 0)); err != nil {
		t.Fatal(err)
	}
	if poll(first, "a") != 0 || poll(other, "b") != 0 {
		t.Fatal("queue has ready work")
	}
	start := reads.n.Load() + peer.n.Load()
	for range 100 {
		if poll(first, "a")+poll(other, "b") != 0 {
			t.Fatal("unexpected queue entry")
		}
	}
	if n := reads.n.Load() + peer.n.Load() - start; n != 0 {
		t.Fatalf("200 idle polls opened %d transactions, want none", n)
	}
	if err := other.applyPollTest(ctx, cellstate.Put(key, 1, 0)); err != nil {
		t.Fatal(err)
	}
	if poll(first, "") != 2 {
		t.Fatal("worker hint hid a current read")
	}
	for deadline := time.Now().Add(5 * time.Second); poll(first, "a") == 0; {
		if time.Now().After(deadline) {
			t.Fatal("missed wakeup")
		}
		time.Sleep(time.Millisecond)
	}
	if poll(other, "b") != 0 {
		t.Fatal("two timer pollers on the same shard")
	}
	if poll(first, "a") != 2 {
		t.Fatal("owner lost work")
	}
	page, err := other.ScanState(ctx, v.ScanStateRequest_builder{Poller: "c", PollerGroup: "other commands", Prefix: other.dueQueue(), Limit: 100}.Build())
	if err != nil || len(page.GetEntries()) != 2 {
		t.Fatalf("a poller of another group = %v, %v, want 2 rows", page, err)
	}
	clock := newTestClock(time.Now().Add(time.Minute))
	other.setClock(clock.Now)
	if poll(other, "b") != 2 {
		t.Fatal("did not take over expired owner")
	}
}

func (g *gateway) applyPollTest(ctx context.Context, change *v.StateChange) error {
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.ApplyStateResponse, error) {
		return g.applyState(tx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{change}}.Build())
	})
	return err
}

func TestWorkerDeadline(t *testing.T) {
	fdbtest.RequireClusters(t)
	domain := rand.Text()
	g, err := openCart("/tmp/4500.cluster", domain, domain)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	ctx := t.Context()
	count := &pollCounter{Transactor: g.db}
	g.db = count
	now := time.Now()
	clock := newTestClock(now)
	g.setClock(clock.Now)
	future := fmt.Sprintf("%s%020d/two", g.dueQueue(), now.Add(time.Hour).UnixMicro())
	if err := g.applyPollTest(ctx, cellstate.Put(future, 1, 0)); err != nil {
		t.Fatal(err)
	}
	req := v.ScanStateRequest_builder{Poller: "worker", Prefix: g.dueQueue(), Limit: 100}.Build()
	poll := func(want int) {
		page, err := g.ScanState(ctx, req)
		if err != nil || len(page.GetEntries()) != want {
			t.Fatalf("poll = %v, %v, want %d rows", page, err, want)
		}
	}
	poll(0)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := g.ScanState(canceled, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled poll = %v", err)
	}
	n := count.n.Load()
	clock.Add(59 * time.Minute)
	poll(0)
	if count.n.Load() != n {
		t.Fatal("polled a future timer early")
	}
	clock.Add(time.Minute)
	poll(1)
	clock.Set(now)
	poll(0)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	slot, _ := g.polls.Load(queueKey{prefix: dueWake})
	if slot.(*queuePoll).watch != nil {
		t.Fatal("watch still held")
	}
}

type sleepingWatch struct{ fdb.FutureNil }

func (sleepingWatch) IsReady() bool { return false }

func TestIdleWatchAllocations(t *testing.T) {
	g := &gateway{shards: 64, domain: "shop", log: logposition.New("src", 64, logposition.Started("one"))}
	g.polls.Store(queueKey{prefix: dueWake}, &queuePoll{watch: sleepingWatch{}})
	req := v.ScanStateRequest_builder{Prefix: g.dueQueue(), Poller: "worker", Limit: 100}.Build()
	got := testing.AllocsPerRun(100, func() {
		res, err := g.ScanState(t.Context(), req)
		if err != nil || len(res.GetEntries()) != 0 {
			t.Fatal(res, err)
		}
	})
	// A sleeping watch only needs to return an empty response.
	if got > 1 {
		t.Errorf("idle poll used %g allocations, want at most 1", got)
	}
}

func TestIdleTimerScan(t *testing.T) {
	log := logposition.New("src", 64, logposition.Started("one"))
	cell := &struct {
		*gateway
		logposition.Log
	}{&gateway{domain: "shop", shards: 64, log: log}, log}
	cell.polls.Store(queueKey{prefix: dueWake}, &queuePoll{watch: sleepingWatch{}})
	ctx := t.Context()
	ready := -1
	var sweep cellstate.DueSweep
	got := testing.AllocsPerRun(100, func() {
		ready = -1
		err := cellstate.FireDue(ctx, cell, 0, cellstate.TimerWorker{Poller: "worker"}, &sweep, func(n int) { ready = n })
		if err != nil || ready != 0 {
			t.Fatal(ready, err)
		}
	})
	// An empty shard needs only the scan request, its prefix and the response.
	if got > 3 {
		t.Fatalf("idle timer scan used %g allocations, want at most 3", got)
	}
}
