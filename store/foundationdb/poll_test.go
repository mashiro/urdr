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
	for _, prefix := range []string{"due/", "pending/"} {
		t.Run(prefix[:len(prefix)-1], func(t *testing.T) {
			poll := func(g *gateway, id string) int {
				got, err := g.ScanState(ctx, v.ScanStateRequest_builder{Poller: id, Prefix: prefix, Limit: 100}.Build())
				if err != nil {
					t.Fatal(err)
				}
				return len(got.GetEntries())
			}
			key := prefix + "00000000000000000001/one"
			if err := other.applyPollTest(ctx, cellstate.Delete(key, cellstate.Any)); err != nil {
				t.Fatal(err)
			}
			if prefix == "due/" {
				// Adding an earlier deadline must wake an idle peer early.
				later := fmt.Sprintf("due/%020d/two", time.Now().Add(time.Hour).UnixMicro())
				if err := other.applyPollTest(ctx, cellstate.Put(later, 1, 0)); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := other.applyPollTest(ctx, cellstate.Delete(later, cellstate.Any)); err != nil {
						t.Error(err)
					}
				}()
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
			want := 1
			if prefix == "due/" {
				want++
			}
			if poll(first, "") != want {
				t.Fatal("worker hint hid a current read")
			}
			for deadline := time.Now().Add(5 * time.Second); poll(first, "a") == 0; {
				if time.Now().After(deadline) {
					t.Fatal("missed wakeup")
				}
				time.Sleep(time.Millisecond)
			}
			if prefix == "due/" {
				if poll(other, "b") != 0 {
					t.Fatal("two timer pollers on the same shard")
				}
				if poll(first, "a") != want {
					t.Fatal("owner lost work")
				}
				clock := newTestClock(time.Now().Add(time.Minute))
				other.setClock(clock.Now)
				if poll(other, "b") != want {
					t.Fatal("did not take over expired owner")
				}
				other.setClock(nil)
			}
			if err := first.applyPollTest(ctx, cellstate.Delete(key, cellstate.Any)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func (g *gateway) applyPollTest(ctx context.Context, change *v.StateChange) error {
	_, err := g.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{change}}.Build())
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
	future := fmt.Sprintf("due/%020d/two", now.Add(time.Hour).UnixMicro())
	if err := g.applyPollTest(ctx, cellstate.Put(future, 1, 0)); err != nil {
		t.Fatal(err)
	}
	req := v.ScanStateRequest_builder{Poller: "worker", Prefix: "due/", Limit: 100}.Build()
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
	slot, _ := g.polls.Load(queueKey{0, "due/"})
	if slot.(*queuePoll).watch != nil {
		t.Fatal("watch still held")
	}
}

type sleepingWatch struct{ fdb.FutureNil }

func (sleepingWatch) IsReady() bool { return false }

func TestIdleWatchAllocations(t *testing.T) {
	g := &gateway{shards: 64, domain: "shop"}
	for _, prefix := range []string{"due/", "pending/"} {
		g.polls.Store(queueKey{0, prefix}, &queuePoll{watch: sleepingWatch{}})
		req := v.ScanStateRequest_builder{Prefix: prefix, Poller: "worker", Limit: 100}.Build()
		got := testing.AllocsPerRun(100, func() {
			res, err := g.ScanState(t.Context(), req)
			if err != nil || len(res.GetEntries()) != 0 {
				t.Fatal(res, err)
			}
		})
		// A sleeping watch only needs to return an empty response.
		if got > 1 {
			t.Errorf("idle %s poll used %g allocations, want at most 1", prefix, got)
		}
	}
}

func TestIdleTimerScan(t *testing.T) {
	cell := &struct {
		*gateway
		logposition.Log
	}{&gateway{domain: "shop", shards: 64}, logposition.Versionstamp("src", 64)}
	cell.polls.Store(queueKey{0, "due/"}, &queuePoll{watch: sleepingWatch{}})
	ctx := t.Context()
	ready := -1
	got := testing.AllocsPerRun(100, func() {
		ready = -1
		err := cellstate.FireDue(ctx, cell, 0, "worker", func(n int) { ready = n }, nil)
		if err != nil || ready != 0 {
			t.Fatal(ready, err)
		}
	})
	// Only the scan request and response are needed for an empty shard.
	if got > 2 {
		t.Fatalf("idle timer scan used %g allocations, want at most 2", got)
	}
}
