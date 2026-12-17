package main

import (
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestStamped(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	pull := v.PullRequest_builder{Subscriber: "sub"}.Build()
	if _, err := a.Pull(ctx, pull); err == nil {
		t.Fatal("missing audit")
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	checkGrant(t, a, b)
}

func TestStampedPage(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	req := decision("x", "a", 0, 33)
	out, err := a.CommitDecision(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := b.CommitDecision(ctx, req)
	if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
		t.Fatal(again, err)
	}
	h, err := a.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "x"}.Build())
	if err != nil || len(h.GetRecords()) != 32 {
		t.Fatal(h, err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	pull := v.PullRequest_builder{Subscriber: "sub"}.Build()
	p, err := b.Pull(ctx, pull)
	if err != nil || len(p.GetRecords()) != 32 || p.GetRecords()[31].GetPosition() != h.GetRecords()[31].GetPosition() {
		t.Fatal(p, err)
	}
	ack := v.AckRequest_builder{Subscriber: "sub", GrantId: p.GetGrantId()}.Build()
	if _, err := a.Ack(ctx, ack); err != nil {
		t.Fatal(err)
	}
	last, err := a.Pull(ctx, pull)
	if err != nil || len(last.GetRecords()) != 1 || last.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(last, err)
	}
	ack.SetGrantId(last.GetGrantId())
	wait := v.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build()
	if ok, err := b.Passed(ctx, wait); err != nil || ok.GetPassed() {
		t.Fatal(ok, err)
	}
	if _, err := b.Ack(ctx, ack); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.Passed(ctx, wait); err != nil || !ok.GetPassed() {
		t.Fatal(ok, err)
	}
	b.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	if _, err := b.Passed(ctx, wait); err == nil {
		t.Fatal("expired audit")
	}
	_, err = a.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(a.key("history", "x", 33)); return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Passed(ctx, wait); err == nil {
		t.Fatal("missing target copy")
	}
	if err := a.auditLog(); err == nil {
		t.Fatal("audit missed deletion")
	}
	if _, err := a.Pull(ctx, pull); err == nil {
		t.Fatal("not fenced")
	}
	t.Setenv("FDB_STAMPED", "")
	if _, err := open(a.domain, a.typ, a.source, 1); err == nil {
		t.Fatal("layout reopened")
	}
}

// A stalled writer must commit beyond a page that was already acknowledged.
// There is no shared counter read that could force the first writer to retry.
func TestStampedLateCommit(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	if err := b.auditLog(); err != nil {
		t.Fatal(err)
	}
	pull := v.PullRequest_builder{Subscriber: "sub"}.Build()
	race := &interleave{Transactor: a.db, beforeCommit: func() {
		if _, err := b.CommitDecision(ctx, decision("early", "x", 0, 1)); err != nil {
			t.Fatal(err)
		}
		p, err := b.Pull(ctx, pull)
		if err != nil || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetStreamId() != "early" {
			t.Fatal(p, err)
		}
		if _, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: p.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}}
	a.db = race
	out, err := a.CommitDecision(ctx, decision("late", "x", 0, 1))
	if err != nil || race.attempts != 1 {
		t.Fatal(race.attempts, err)
	}
	p, err := b.Pull(ctx, pull)
	if err != nil || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(p, err)
	}
	if err := b.auditLog(); err != nil {
		t.Fatal(err)
	}
}

func TestStampedAuditFence(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("x", "a", 0, 65)); err != nil {
		t.Fatal(err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	h, err := a.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "x"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := a.stamp(0, h.GetRecords()[15].GetPosition())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(a.key("log", 0, stamp)); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	poll := v.PullRequest_builder{Subscriber: "sub"}.Build()
	p, err := a.Pull(ctx, poll)
	if err != nil || len(p.GetRecords()) != 32 || p.GetRecords()[31].GetVersion() != 33 {
		t.Fatal(p, err)
	}
	if _, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: p.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	wait := v.PassedRequest_builder{Subscriber: "sub", Token: p.GetRecords()[31].GetPosition()}.Build()
	if ok, err := a.Passed(ctx, wait); err != nil || !ok.GetPassed() {
		t.Fatal(ok, err)
	}
	second, err := a.Pull(ctx, poll)
	if err != nil || len(second.GetRecords()) != 32 {
		t.Fatal(second, err)
	}
	if err := a.auditLog(); err == nil {
		t.Fatal("missed missing log")
	}
	if _, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: second.GetGrantId()}.Build()); err == nil {
		t.Fatal("ack after audit failure")
	}
	if _, err := b.Passed(ctx, wait); err == nil {
		t.Fatal("wait after audit failure")
	}
	if _, err := b.Pull(ctx, poll); err == nil {
		t.Fatal("pull after audit failure")
	}
}

func TestStampedNoEvents(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	for _, key := range []string{"empty", "rejected"} {
		r := decision("x", key, 0, 0)
		if key == "rejected" {
			r.SetRejection([]byte("no"))
		}
		out, err := a.CommitDecision(ctx, r)
		if err != nil || out.GetToken() != "" {
			t.Fatal(out, err)
		}
		replay, err := b.CommitDecision(ctx, r)
		if err != nil || !replay.GetReplayed() || replay.GetToken() != "" || string(replay.GetRejection()) != string(r.GetRejection()) {
			t.Fatal(replay, err)
		}
	}
	if err := b.auditLog(); err != nil {
		t.Fatal(err)
	}
	p, err := a.Pull(ctx, v.PullRequest_builder{Subscriber: "sub"}.Build())
	if err != nil || p.GetGrantId() != "" {
		t.Fatal(p, err)
	}
}

func TestStampedConcurrentGrants(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	checkConcurrentGrants(t, a, b)
}

func TestStampedCombined(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	checkCombinedRead(t)
}

// A later append must not invalidate a grant over an already committed page.
func TestStampedAppendDuringPull(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	write := func(id string) string {
		out, err := b.CommitDecision(ctx, decision(id, "x", 0, 1))
		if err != nil {
			t.Fatal(err)
		}
		return out.GetToken()
	}
	first := write("first")
	var second string
	race := &interleave{Transactor: a.db, beforeCommit: func() { second = write("second") }}
	a.db = race
	req := v.PullRequest_builder{Subscriber: "sub"}.Build()
	p, err := a.Pull(ctx, req)
	if err != nil || race.attempts != 1 || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetPosition() != first {
		t.Fatalf("attempts=%d records=%d err=%v", race.attempts, len(p.GetRecords()), err)
	}
	if _, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "sub", GrantId: p.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	p, err = b.Pull(ctx, req)
	if err != nil || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetPosition() != second {
		t.Fatal(p, err)
	}
}

func TestStampedSelectedLaneConflict(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	checkSelectedLaneConflict(t, a, b)
}

func TestStampedPageMutationDuringPull(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	out, err := b.CommitDecision(ctx, decision("first", "x", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := a.stamp(0, out.GetToken())
	if err != nil {
		t.Fatal(err)
	}
	race := &interleave{Transactor: a.db, beforeCommit: func() {
		_, err := b.db.Transact(func(tx fdb.Transaction) (any, error) {
			tx.Clear(b.key("log", 0, stamp))
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}}
	a.db = race
	p, err := a.Pull(ctx, v.PullRequest_builder{Subscriber: "sub"}.Build())
	if err == nil || race.attempts != 2 || p.GetGrantId() != "" {
		t.Fatal(p, err, race.attempts)
	}
}

func TestStampedHeadProbe(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	for _, id := range []string{"empty", "reject"} {
		r := decision(id, "zero", 0, 0)
		if id == "reject" {
			r.SetRejection([]byte("no"))
		}
		if out, e := a.CommitDecision(ctx, r); e != nil || out.GetReplayed() {
			t.Fatal(out, e)
		}
		h, e := b.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: id}.Build())
		if e != nil || len(h.GetRecords()) != 0 {
			t.Fatal(h, e)
		}
		for i := 0; i < 2; i++ {
			out, e := b.CommitDecision(ctx, r)
			if e != nil || !out.GetReplayed() || out.GetVersion() != 0 || string(out.GetRejection()) != string(r.GetRejection()) {
				t.Fatal(out, e)
			}
			change := decision(id, "zero", 0, 1)
			change.SetPayload([]byte("different"))
			if _, e := a.CommitDecision(ctx, change); e == nil {
				t.Fatal("accepted changed payload")
			}
			if i == 0 {
				req := decision(id, "append", 0, 1)
				first, e := a.CommitDecision(ctx, req)
				if e != nil || first.GetToken() == "" {
					t.Fatal(first, e)
				}
				again, e := b.CommitDecision(ctx, req)
				if e != nil || !again.GetReplayed() || again.GetToken() != first.GetToken() {
					t.Fatal(again, e)
				}
			}
		}
	}
	if e := a.auditLog(); e != nil {
		t.Fatal(e)
	}
}

func TestStampedHeadProbeRace(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	a, b := pair(t, 1)
	type result struct {
		out *v.CommitDecisionResponse
		err error
	}
	results := make(chan result, 2)
	for i, g := range []*gateway{a, b} {
		go func() {
			req := decision("cart", "same", 0, i)
			if i == 0 {
				req.SetRejection([]byte("no"))
			}
			out, err := g.CommitDecision(t.Context(), req)
			results <- result{out, err}
		}()
	}
	x, y := <-results, <-results
	if x.err != nil || y.err != nil || x.out.GetReplayed() == y.out.GetReplayed() || x.out.GetToken() != y.out.GetToken() || x.out.GetVersion() != y.out.GetVersion() || string(x.out.GetRejection()) != string(y.out.GetRejection()) {
		t.Fatal(x.out, x.err, y.out, y.err)
	}
	h, err := a.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamId: "cart"}.Build())
	if err != nil || uint64(len(h.GetRecords())) != x.out.GetVersion() {
		t.Fatal(h, err)
	}
	if err := b.auditLog(); err != nil {
		t.Fatal(err)
	}
}
