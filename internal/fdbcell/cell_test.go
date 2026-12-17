//go:build fdb

package fdbcell

import (
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/fdbcell/history"
	"google.golang.org/protobuf/proto"
)

func TestCells(t *testing.T) {
	a, err := Open("/tmp/4500.cluster", "left", "A")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open("/tmp/4500.cluster", "left", "B"); err == nil {
		t.Fatal("source rebound")
	}
	if _, err := Open("/tmp/4500.cluster", "other", "A"); err == nil {
		t.Fatal("domain rebound")
	}
	b, err := Open("/tmp/4501.cluster", "right", "B")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, g := range []*gateway{a, b} {
		if _, err := g.CommitDecision(ctx, decision("shared", "first", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	peer, err := Open("/tmp/4500.cluster", "left", "A")
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for i, g := range []*gateway{a, peer} {
		go func() {
			_, err := g.CommitDecision(ctx, decision("shared", []string{"x", "y"}[i], 1, 1))
			results <- err
		}()
	}
	x, y := <-results, <-results
	if x == nil {
		x, y = y, x
	}
	if connect.CodeOf(x) != connect.CodeAborted || y != nil {
		t.Fatal(x, y)
	}
}

func decision(id, key string, expected uint64, n int) *v.CommitDecisionRequest {
	events := make([]*v.DecidedEvent, n)
	for i := range events {
		events[i] = v.DecidedEvent_builder{EventCase: "added", Data: []byte{byte(i)}}.Build()
	}
	return v.CommitDecisionRequest_builder{StreamId: id, Command: "add", CommandId: key, Payload: []byte(key), ExpectedVersion: expected, Events: events}.Build()
}

func TestPacket(t *testing.T) {
	ctx := t.Context()
	g, e := Open("/tmp/4500.cluster", "packet", "packet")
	if e != nil {
		t.Fatal(e)
	}
	a, b := decision("a", "one", 0, 2), decision("b", "two", 0, 3)
	out, errs := g.commitPacket(ctx, []*v.CommitDecisionRequest{a, b})
	if errs[0] != nil || errs[1] != nil {
		t.Fatal(errs)
	}
	sa, ea := g.stamp(g.shard("a"), out[0].GetToken())
	sb, eb := g.stamp(g.shard("b"), out[1].GetToken())
	if ea != nil || eb != nil || sa.TransactionVersion != sb.TransactionVersion || sa.UserVersion != 1 || sb.UserVersion != 4 {
		t.Fatal(sa, sb, ea, eb)
	}
	peer, e := Open("/tmp/4500.cluster", "packet", "packet")
	if e != nil {
		t.Fatal(e)
	}
	for i, r := range []*v.CommitDecisionRequest{a, b} {
		got, err := peer.CommitDecision(ctx, r)
		if err != nil || !got.GetReplayed() || got.GetToken() != out[i].GetToken() {
			t.Fatal(got, err)
		}
	}
	a.SetPayload([]byte("changed"))
	if _, err := peer.CommitDecision(ctx, a); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	_, errs = g.commitPacket(ctx, []*v.CommitDecisionRequest{decision("a", "stale", 0, 1), decision("b", "next", 3, 1)})
	if connect.CodeOf(errs[0]) != connect.CodeAborted || errs[1] != nil {
		t.Fatal(errs)
	}
}

func TestRecovery(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	reopen := func() *gateway {
		g, e := Open("/tmp/4501.cluster", "delivery", "delivery")
		if e != nil {
			t.Fatal(e)
		}
		g.now = func() time.Time { return now }
		return g
	}
	g := reopen()
	db, e := pgxpool.New(ctx, "host=/var/run/postgresql user=postgres dbname=postgres")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	r, e := history.Open(ctx, db, g.source, g.CompactPosition)
	if e != nil {
		t.Fatal(e)
	}
	first, e := g.CommitDecision(ctx, decision("cart", "first", 0, 256))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = g.CommitDecision(ctx, decision("cart", "next", 256, 1)); e != nil {
		t.Fatal(e)
	}
	if e = g.Audit(); e != nil {
		t.Fatal(e)
	}
	req := v.PullRequest_builder{Subscriber: "copy"}.Build()
	ack := func(p *v.PullResponse) *v.AckRequest {
		return v.AckRequest_builder{Subscriber: "copy", GrantId: p.GetGrantId()}.Build()
	}
	p, e := g.Pull(ctx, req)
	if e != nil || len(p.GetRecords()) != 256 {
		t.Fatal(e, len(p.GetRecords()))
	}
	if e = r.Save(ctx, p.GetRecords()); e != nil {
		t.Fatal(e)
	}
	passed := func(want bool) {
		got, e := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "copy", Token: first.GetToken()}.Build())
		if e != nil || got.GetPassed() != want {
			t.Fatal(got, e)
		}
	}
	passed(false)
	now = now.Add(lease + 2*skew)
	g = reopen()
	q, e := g.Pull(ctx, req)
	if e != nil || len(q.GetRecords()) != 256 || q.GetGrantId() == p.GetGrantId() {
		t.Fatal(e)
	}
	for i, rec := range q.GetRecords() {
		if rec.GetVersion() != uint64(i+1) || !proto.Equal(rec, p.GetRecords()[i]) {
			t.Fatal(i)
		}
	}
	if _, e = g.Ack(ctx, ack(p)); connect.CodeOf(e) != connect.CodeAborted {
		t.Fatal(e)
	}
	g.AttachReplica(r)
	bad := proto.CloneOf(q)
	bad.GetRecords()[0].GetEvent().SetData([]byte("conflicting copy"))
	if _, e = g.CopyAndAdvance(ctx, "copy", bad); e == nil {
		t.Fatal("copy conflict accepted")
	}
	passed(false)
	next, e := g.CopyAndAdvance(ctx, "copy", q)
	if e != nil || len(next.GetRecords()) != 1 || next.GetRecords()[0].GetVersion() != 257 {
		t.Fatal(next, e)
	}
	passed(true)
	if _, e = g.CopyAndAdvance(ctx, "copy", next); e != nil {
		t.Fatal(e)
	}
	if rows := r.Read(ctx, "cart", 0, 257); len(rows) != 257 {
		t.Fatal(len(rows))
	}

	page, e := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "cart", AfterVersion: 255}.Build())
	if e != nil || len(page.GetRecords()) != 2 || page.GetRecords()[0].GetPosition() != first.GetToken() {
		t.Fatal(page, e)
	}
}

// TestIndependentBindings shows the limit of database-local ownership.
func TestIndependentBindings(t *testing.T) {
	for _, path := range []string{"/tmp/4500.cluster", "/tmp/4501.cluster"} {
		g, err := Open(path, "duplicated", "duplicated")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = g.CommitDecision(t.Context(), decision("same", "same", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConcurrentReplay(t *testing.T) {
	g, e := Open("/tmp/4500.cluster", "replay", "replay")
	if e != nil {
		t.Fatal(e)
	}
	c := g.Client()
	results := make(chan answer, 8)
	for range 8 {
		go func() {
			out, err := c.CommitDecision(t.Context(), decision("shared", "key", 0, 1))
			results <- answer{out, err}
		}()
	}
	fresh := 0
	token := ""
	for range 8 {
		r := <-results
		if r.err != nil || r.out.GetToken() == "" || token != "" && token != r.out.GetToken() {
			t.Fatal(r.err, r.out)
		}
		token = r.out.GetToken()
		if !r.out.GetReplayed() {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatal(fresh)
	}
	for i := 1; i < 18; i++ {
		if _, e = c.CommitDecision(t.Context(), decision("shared", strconv.Itoa(i), uint64(i), 1)); e != nil {
			t.Fatal(e)
		}
	}
	page, e := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamId: "shared"}.Build())
	if e != nil || len(page.GetRecords()) != 18 || page.GetRecords()[0].GetPosition() != token {
		t.Fatal(e, page)
	}
	for i, r := range page.GetRecords() {
		if r.GetVersion() != uint64(i+1) {
			t.Fatal(i, r)
		}
	}
}

func TestSourceScope(t *testing.T) {
	ctx := t.Context()
	db, e := pgxpool.New(ctx, "host=/var/run/postgresql user=postgres dbname=postgres")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var first *v.PullResponse
	for i, path := range []string{"/tmp/4500.cluster", "/tmp/4501.cluster"} {
		name := "shop" + strconv.Itoa(i)
		g, e := Open(path, name, name)
		if e != nil {
			t.Fatal(e)
		}
		r, e := history.Open(ctx, db, name, g.CompactPosition)
		if e != nil {
			t.Fatal(e)
		}
		g.AttachReplica(r)
		if _, e = g.CommitDecision(ctx, decision("same", "same", 0, 1)); e != nil {
			t.Fatal(e)
		}
		if e = g.Audit(); e != nil {
			t.Fatal(e)
		}
		p, e := g.Pull(ctx, v.PullRequest_builder{Subscriber: "copy"}.Build())
		if e != nil || len(p.GetRecords()) != 1 {
			t.Fatal(p, e)
		}
		if first == nil {
			first = p
		} else {
			if e = r.Save(ctx, first.GetRecords()); e == nil {
				t.Fatal("foreign position accepted")
			}
			if _, e = g.Ack(ctx, v.AckRequest_builder{Subscriber: "copy", GrantId: first.GetGrantId()}.Build()); connect.CodeOf(e) != connect.CodeAborted {
				t.Fatal(e)
			}
			if rows := r.Read(ctx, "same", 0, 1); len(rows) != 0 {
				t.Fatal("foreign history")
			}
		}
		if _, e = g.CopyAndAdvance(ctx, "copy", p); e != nil {
			t.Fatal(e)
		}
		if rows := r.Read(ctx, "same", 0, 1); !proto.Equal(rows[1], p.GetRecords()[0]) {
			t.Fatal(rows)
		}
	}
}
