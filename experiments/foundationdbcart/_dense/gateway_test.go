package main

import (
	"encoding/json"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func decision(id, key string, expected uint64, n int) *v.CommitDecisionRequest {
	events := make([]*v.DecidedEvent, n)
	for i := range events {
		events[i] = v.DecidedEvent_builder{EventCase: "added", Data: []byte{byte(i)}}.Build()
	}
	return v.CommitDecisionRequest_builder{StreamId: id, Command: "add", CommandId: key, Payload: []byte(key), ExpectedVersion: expected, Events: events}.Build()
}

func TestDense(t *testing.T) {
	ctx := t.Context()
	a, err := open(t.Name(), "cart", "source", 0)
	if err != nil {
		t.Fatal(err)
	}
	b, err := open(t.Name(), "cart", "source", 64)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := open(t.Name(), "cart", "source", 2); err == nil {
		t.Fatal("shards changed")
	}
	if _, err := open(t.Name(), "cart", "other", 64); err == nil {
		t.Fatal("source changed")
	}
	r := decision("A", "first", 0, 3)
	out, err := a.CommitDecision(ctx, r)
	sh := store.Shard(store.StreamRef{Type: "cart", ID: "A"}, 64)
	if err != nil || out.GetToken() != store.ScopePosition("source", store.EventKey{Shard: sh, Seq: 3}.String()) {
		t.Fatal(out, err)
	}
	again, err := b.CommitDecision(ctx, r)
	if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
		t.Fatal(again, err)
	}
	r.SetPayload(nil)
	if _, err = b.CommitDecision(ctx, r); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
}

func TestGrant(t *testing.T) {
	a, b := pair(t, 1)
	checkGrant(t, a, b)
}

func TestWindowGrant(t *testing.T) {
	a, b := pair(t, 64)
	a.windowed, b.windowed = true, true
	checkGrant(t, a, b)
}

func checkGrant(t *testing.T, a, b *gateway) {
	ctx := t.Context()
	now := time.Now()
	a.now = func() time.Time { return now }
	b.now = a.now
	out, err := a.CommitDecision(ctx, decision("A", "x", 0, 3))
	if err != nil {
		t.Fatal(err)
	}
	pull := func(g *gateway, name string) string {
		p, e := g.Pull(ctx, v.PullRequest_builder{Subscriber: name}.Build())
		if e != nil {
			t.Fatal(e)
		}
		return p.GetGrantId()
	}
	ack := func(name, id string, want bool) {
		t.Helper()
		_, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: id}.Build())
		if (err == nil) != want {
			t.Fatal(id, err)
		}
	}
	old := pull(a, "fast")
	slow := pull(b, "slow")
	if old == "" || slow == "" || pull(b, "fast") != "" {
		t.Fatal("grant isolation")
	}
	ack("slow", old, false)
	var forged grant
	if json.Unmarshal([]byte(old), &forged) != nil {
		t.Fatal(old)
	}
	forged.End--
	raw, _ := json.Marshal(forged)
	ack("fast", string(raw), false)
	now = now.Add(time.Minute)
	ack("fast", old, false)
	next := pull(b, "fast")
	var replacement grant
	if json.Unmarshal([]byte(next), &replacement) != nil || replacement.Generation != forged.Generation+1 || replacement.Nonce == forged.Nonce || replacement.After != forged.After {
		t.Fatal("stale grant")
	}
	ack("fast", old, false)
	ack("fast", next, true)
	ack("fast", next, false)
	for _, name := range []string{"slow", "fast"} {
		p, e := a.Passed(ctx, v.PassedRequest_builder{Subscriber: name, Token: out.GetToken()}.Build())
		if e != nil || p.GetPassed() != (name == "fast") {
			t.Fatal(p, e)
		}
	}
	for _, bad := range []string{"", "0:1", store.ScopePosition("other", "0:1"), a.position(a.shards, 1), a.position(a.shard("A"), 4), store.ScopePosition("source", "0:0")} {
		if _, err := a.Passed(ctx, v.PassedRequest_builder{Subscriber: "fast", Token: bad}.Build()); err == nil {
			t.Fatal(bad)
		}
	}
}

func pair(t *testing.T, n int) (*gateway, *gateway) {
	return shopPair(t, n, "")
}

func shopPair(t *testing.T, n int, shop string) (*gateway, *gateway) {
	domain := t.Name()
	if shop != "" {
		domain += "-shop-" + shop
	}
	t.Helper()
	newGateway := func() *gateway {
		g, err := open(domain, "cart", "source-"+domain, n)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	return newGateway(), newGateway()
}
