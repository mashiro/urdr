//go:build densesystem

package main

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridAdvance(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD"} {
		t.Setenv(name, "1")
	}
	a, b := pair(t, 1)
	now := time.Now()
	a.now = func() time.Time { return now }
	b.now = a.now
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("c", "one", 0, 65)); err != nil {
		t.Fatal(err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	req := v.PullRequest_builder{Subscriber: "live"}.Build()
	first, err := a.Pull(ctx, req)
	if err != nil || len(first.GetRecords()) != 32 {
		t.Fatal(first, err)
	}
	ack := func(p *v.PullResponse) *v.AckRequest {
		return v.AckRequest_builder{Subscriber: "live", GrantId: p.GetGrantId()}.Build()
	}
	second, err := a.ack(ctx, ack(first), true)
	if err != nil || len(second.GetRecords()) != 32 || second.GetRecords()[0].GetVersion() != 33 {
		t.Fatal(second, err)
	}
	if _, err := b.ack(ctx, ack(first), true); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if p, err := b.Pull(ctx, req); err != nil || len(p.GetRecords()) != 0 {
		t.Fatal(p, err)
	}
	now = now.Add(lease + 2*skew)
	if _, err := a.ack(ctx, ack(second), true); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	replay, err := b.Pull(ctx, req)
	if err != nil || len(replay.GetRecords()) != 32 || replay.GetRecords()[31].GetPosition() != second.GetRecords()[31].GetPosition() {
		t.Fatal(replay, err)
	}
	last, err := b.ack(ctx, ack(replay), true)
	if err != nil || len(last.GetRecords()) != 1 || last.GetRecords()[0].GetVersion() != 65 {
		t.Fatal(last, err)
	}
	end, err := b.ack(ctx, ack(last), true)
	if err != nil || len(end.GetRecords()) != 0 || end.GetGrantId() != "" {
		t.Fatal(end, err)
	}
	passed, err := a.Passed(ctx, v.PassedRequest_builder{Subscriber: "live", Token: last.GetRecords()[0].GetPosition()}.Build())
	if err != nil || !passed.GetPassed() {
		t.Fatal(passed, err)
	}
}

func TestHybridAdvanceGap(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE"} {
		t.Setenv(name, "1")
	}
	a, b := pair(t, 1)
	ctx := t.Context()
	out, err := a.CommitDecision(ctx, decision("x", "test", 0, 33))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	req := v.PullRequest_builder{Subscriber: "live"}.Build()
	first, err := a.Pull(ctx, req)
	if err != nil || len(first.GetRecords()) != 32 {
		t.Fatal(first, err)
	}
	stamp, err := a.stamp(0, out.GetToken())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Clear(a.key("log", 0, stamp))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ack(ctx, v.AckRequest_builder{Subscriber: "live", GrantId: first.GetGrantId()}.Build(), true); err == nil {
		t.Fatal("skipped a missing page")
	}
	now := time.Now().Add(lease + 2*skew)
	b.now = func() time.Time { return now }
	again, err := b.Pull(ctx, req)
	if err != nil || len(again.GetRecords()) != 32 || again.GetRecords()[0].GetPosition() != first.GetRecords()[0].GetPosition() {
		t.Fatal("old grant did not roll back", again, err)
	}
}
