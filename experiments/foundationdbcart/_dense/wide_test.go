package main

import (
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestStampedWideDelivery(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_WIDE_PULL", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("cart", "first", 0, 256)); err != nil {
		t.Fatal(err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	pull := v.PullRequest_builder{Subscriber: "s"}.Build()
	p, err := a.Pull(ctx, pull)
	if err != nil || len(p.GetRecords()) != 256 {
		t.Fatalf("got %d rows: %v", len(p.GetRecords()), err)
	}
	history, err := a.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "cart"}.Build())
	if err != nil || len(history.GetRecords()) != 32 {
		t.Fatal("history changed", err)
	}
	old := p.GetGrantId()
	last := p.GetRecords()[255].GetPosition()
	wait := v.PassedRequest_builder{Subscriber: "s", Token: last}.Build()
	if ok, e := b.Passed(ctx, wait); e != nil || ok.GetPassed() {
		t.Fatal("passed before ack", e)
	}
	if _, e := a.CommitDecision(ctx, decision("cart", "next", 256, 1)); e != nil {
		t.Fatal(e)
	}
	b.widePull = false
	now := time.Now().Add(lease + 2*skew)
	b.now = func() time.Time { return now }
	replay, e := b.Pull(ctx, pull)
	if e != nil || len(replay.GetRecords()) != 256 || replay.GetRecords()[255].GetPosition() != last {
		t.Fatal("changed retry boundary", e)
	}
	ack := v.AckRequest_builder{Subscriber: "s", GrantId: old}.Build()
	if _, e := a.Ack(ctx, ack); e == nil {
		t.Fatal("accepted stale ack")
	}
	ack.SetGrantId(replay.GetGrantId())
	if _, e := a.Ack(ctx, ack); e != nil {
		t.Fatal(e)
	}
	if ok, e := b.Passed(ctx, wait); e != nil || !ok.GetPassed() {
		t.Fatal("progress missing", e)
	}
	if next, e := a.Pull(ctx, pull); e != nil || len(next.GetRecords()) != 1 || next.GetRecords()[0].GetVersion() != 257 {
		t.Fatal("lost suffix", e)
	}
}

func TestStampedWideBytes(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_WIDE_PULL", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	for i := range 6 {
		r := decision("cart", string(rune('a'+i)), uint64(16*i), 16)
		for _, event := range r.GetEvents() {
			event.SetData(make([]byte, 48<<10))
		}
		if _, e := a.CommitDecision(ctx, r); e != nil {
			t.Fatal(e)
		}
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	var seen int
	for seen < 96 {
		p, e := b.Pull(ctx, v.PullRequest_builder{Subscriber: "s"}.Build())
		if e != nil || len(p.GetRecords()) == 0 || proto.Size(p) > 2<<20+32<<10 {
			t.Fatal("response size", proto.Size(p), e)
		}
		for _, r := range p.GetRecords() {
			seen++
			if int(r.GetVersion()) != seen {
				t.Fatal("gap")
			}
		}
		if _, e := a.Ack(ctx, v.AckRequest_builder{Subscriber: "s", GrantId: p.GetGrantId()}.Build()); e != nil {
			t.Fatal(e)
		}
	}
}
