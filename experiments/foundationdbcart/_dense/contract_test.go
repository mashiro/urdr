package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

func wire(url string) urdrv1connect.ClusterServiceClient {
	return urdrv1connect.NewClusterServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, url)))
}

func endpoint(t *testing.T, g *gateway) urdrv1connect.ClusterServiceClient {
	s := httptest.NewServer(handler(g))
	t.Cleanup(s.Close)
	return wire(s.URL)
}

func TestRace(t *testing.T) {
	a, b := pair(t, 2)
	checkRace(t, a, b)
}

func TestBatchRace(t *testing.T) {
	a, b := pair(t, 2)
	for _, g := range []*gateway{a, b} {
		g.writes = newBatcher(g, maxBatchWidth)
		t.Cleanup(g.writes.close)
	}
	checkRace(t, a, b)
}

func checkRace(t *testing.T, a, b *gateway) {
	clients := []urdrv1connect.ClusterServiceClient{endpoint(t, a), endpoint(t, b)}
	ctx := t.Context()
	for _, mode := range []string{"same", "changed", "stale"} {
		var wg sync.WaitGroup
		type result struct {
			out *v.CommitDecisionResponse
			err error
		}
		results := make(chan result, 2)
		for i, c := range clients {
			wg.Go(func() {
				r := decision(mode, "id", 0, 2)
				if i == 1 {
					switch mode {
					case "changed":
						r.SetPayload(nil)
					case "stale":
						r.SetCommandId("other")
					}
				}
				o, e := c.CommitDecision(ctx, r)
				results <- result{o, e}
			})
		}
		wg.Wait()
		x, y := <-results, <-results
		if x.err != nil {
			x, y = y, x
		}
		if x.err != nil || x.out.GetVersion() != 2 {
			t.Fatal(x.err)
		}
		switch mode {
		case "same":
			if y.err != nil || x.out.GetReplayed() == y.out.GetReplayed() || x.out.GetToken() != y.out.GetToken() {
				t.Fatal(x, y)
			}
		case "changed":
			if connect.CodeOf(y.err) != connect.CodeInvalidArgument {
				t.Fatal(y.err)
			}
		case "stale":
			if connect.CodeOf(y.err) != connect.CodeAborted {
				t.Fatal(y.err)
			}
		}
	}
}

func TestOrder(t *testing.T) {
	a, b := pair(t, 2)
	checkOrder(t, a, b)
}

func TestBatchOrder(t *testing.T) {
	a, b := pair(t, 2)
	for _, g := range []*gateway{a, b} {
		g.writes = newBatcher(g, maxBatchWidth)
		t.Cleanup(g.writes.close)
	}
	checkOrder(t, a, b)
}

func checkOrder(t *testing.T, a, b *gateway) {
	clients := []urdrv1connect.ClusterServiceClient{endpoint(t, a), endpoint(t, b)}
	ctx := t.Context()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			id := fmt.Sprint(i)
			c := clients[i%2]
			out, e := c.CommitDecision(ctx, decision(id, "cmd", 0, 10))
			if e != nil {
				t.Error(e)
				return
			}
			history, e := clients[1-i%2].ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: id}.Build())
			if e != nil || len(history.GetRecords()) != 10 || history.GetRecords()[9].GetPosition() != out.GetToken() {
				t.Error(history, e)
			}
		})
	}
	wg.Wait()
	req := v.PullRequest_builder{Subscriber: "reader"}.Build()
	counts := [2]uint64{}
	seen := map[string]uint64{}
	for i := range 6 {
		p, e := clients[0].Pull(ctx, req)
		if e != nil || len(p.GetRecords()) == 0 {
			t.Fatal(p, e)
		}
		j := a.shard(p.GetRecords()[0].GetStreamId())
		if i == 1 && counts[j] != 0 {
			t.Fatal("cold shard missed")
		}
		for _, rec := range p.GetRecords() {
			id := rec.GetStreamId()
			counts[j]++
			seen[id]++
			if a.shard(id) != j || rec.GetPosition() != a.position(j, counts[j]) || rec.GetVersion() != seen[id] {
				t.Fatal(rec)
			}
		}
		if _, err := clients[1].Ack(ctx, v.AckRequest_builder{Subscriber: "reader", GrantId: p.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if counts != [2]uint64{80, 80} || len(seen) != 16 {
		t.Fatal(counts, seen)
	}
	p, e := clients[0].Passed(ctx, v.PassedRequest_builder{Subscriber: "reader", Token: store.ScopePosition(a.source, "0:80,1:80")}.Build())
	if e != nil || !p.GetPassed() {
		t.Fatal(p, e)
	}
}

func TestAtomic(t *testing.T) {
	a, b := pair(t, 1)
	ctx := t.Context()
	r := decision("A", "x", 0, 2)
	r.GetEvents()[1].SetData(make([]byte, maxValue))
	if _, e := a.CommitDecision(ctx, r); connect.CodeOf(e) != connect.CodeInvalidArgument {
		t.Fatal(e)
	}
	_, err := b.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		for _, k := range []fdb.Key{a.key("head", "A"), a.key("counter", 0), a.key("history", "A", 1), a.key("log", 0, 1), a.key("outcome", "A", "x")} {
			if tx.Get(k).MustGet() != nil {
				return nil, fmt.Errorf("partial commit %x", k)
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, reject := range []bool{false, true} {
		r := decision("A", fmt.Sprint(reject), 0, 0)
		if reject {
			r.SetRejection([]byte("no"))
		}
		out, e := a.CommitDecision(ctx, r)
		if e != nil || out.GetToken() != "" || out.GetVersion() != 0 {
			t.Fatal(out, e)
		}
	}
	out, e := a.CommitDecision(ctx, decision("A", "ok", 0, 40))
	if e != nil || out.GetToken() != a.position(0, 40) {
		t.Fatal(out, e)
	}
	first, e := b.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "A"}.Build())
	if e != nil || len(first.GetRecords()) != pageSize {
		t.Fatal(first, e)
	}
	if _, e = a.CommitDecision(ctx, decision("A", "next", 40, 1)); e != nil {
		t.Fatal(e)
	}
	page, e := b.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "A", AfterVersion: pageSize, ThroughVersion: first.GetThroughVersion()}.Build())
	if e != nil || len(page.GetRecords()) != 8 || page.GetRecords()[7].GetPosition() != out.GetToken() {
		t.Fatal(page, e)
	}
	for _, reject := range []bool{false, true} {
		r := decision("A", fmt.Sprint(reject), 0, 0)
		if reject {
			r.SetRejection([]byte("no"))
		}
		out, e := b.CommitDecision(ctx, r)
		if e != nil || !out.GetReplayed() || out.GetVersion() != 0 || out.GetToken() != "" || (string(out.GetRejection()) == "no") != reject {
			t.Fatal(out, e)
		}
		stale := proto.CloneOf(r)
		stale.SetCommandId("stale")
		if _, e := a.CommitDecision(ctx, stale); connect.CodeOf(e) != connect.CodeAborted {
			t.Fatal(e)
		}
	}
}

func TestGap(t *testing.T) {
	for _, kind := range []string{"log", "history"} {
		t.Run(kind, func(t *testing.T) {
			a, b := pair(t, 1)
			ctx := t.Context()
			out, err := a.CommitDecision(ctx, decision("A", "key", 0, 3))
			if err != nil {
				t.Fatal(err)
			}
			p, e := a.Pull(ctx, v.PullRequest_builder{Subscriber: "one"}.Build())
			if e != nil {
				t.Fatal(e)
			}
			k := a.key("log", 0, 2)
			if kind == "history" {
				k = a.key("history", "A", 2)
			}
			if _, e = a.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(k); return nil, nil }); e != nil {
				t.Fatal(e)
			}
			if _, e = b.Ack(ctx, v.AckRequest_builder{Subscriber: "one", GrantId: p.GetGrantId()}.Build()); connect.CodeOf(e) != connect.CodeDataLoss {
				t.Fatal(e)
			}
			if _, e = b.Pull(ctx, v.PullRequest_builder{Subscriber: "two"}.Build()); connect.CodeOf(e) != connect.CodeDataLoss {
				t.Fatal(e)
			}
			passed, e := b.Passed(ctx, v.PassedRequest_builder{Subscriber: "one", Token: out.GetToken()}.Build())
			if e != nil || passed.GetPassed() {
				t.Fatal(passed, e)
			}
			if kind == "history" {
				if _, e = b.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "A"}.Build()); connect.CodeOf(e) != connect.CodeDataLoss {
					t.Fatal(e)
				}
			}
		})
	}
}

func TestMissingTail(t *testing.T) {
	a, b := pair(t, 1)
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("A", "cmd", 0, 1)); err != nil {
		t.Fatal(err)
	}
	req := v.PullRequest_builder{Subscriber: "one"}.Build()
	p, err := a.Pull(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(a.key("counter", 0)); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Ack(ctx, v.AckRequest_builder{Subscriber: "one", GrantId: p.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("missing counter accepted", err)
	}
	if _, err = b.Pull(ctx, req); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("lost active range", err)
	}
}
