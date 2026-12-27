package foundationdb

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb/internal/history"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type testClock struct {
	ns atomic.Int64
}

func newTestClock(t time.Time) *testClock {
	c := &testClock{}
	c.ns.Store(t.UnixNano())
	return c
}

func (c *testClock) Now() time.Time      { return time.Unix(0, c.ns.Load()) }
func (c *testClock) Set(t time.Time)     { c.ns.Store(t.UnixNano()) }
func (c *testClock) Add(d time.Duration) { c.ns.Add(int64(d)) }

// openCart binds a two-shard cart gateway to one durable database.
func openCart(path, domain, source string) (*gateway, error) {
	return openGateway(path, domain, source, 2)
}

func TestCells(t *testing.T) {
	fdbtest.RequireClusters(t)
	a, err := openCart("/tmp/4500.cluster", "left", "A")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openCart("/tmp/4500.cluster", "left", "B"); err == nil {
		t.Fatal("source rebound")
	}
	if _, err := openCart("/tmp/4500.cluster", "other", "A"); err == nil {
		t.Fatal("domain rebound")
	}
	b, err := openCart("/tmp/4501.cluster", "right", "B")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, g := range []*gateway{a, b} {
		if _, err := g.CommitDecision(ctx, decision("shared", "first", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	peer, err := openCart("/tmp/4500.cluster", "left", "A")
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
	return v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: key, Payload: []byte(key), ExpectedVersion: expected, Events: events}.Build()
}

func TestPacket(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, e := openCart("/tmp/4500.cluster", "packet", "packet")
	if e != nil {
		t.Fatal(e)
	}
	a, b := decision("a", "one", 0, 2), decision("b", "two", 0, 3)
	out, errs := g.commitPacket(ctx, []*v.CommitDecisionRequest{a, b})
	if errs[0] != nil || errs[1] != nil {
		t.Fatal(errs)
	}
	sa, ea := g.stamp(g.shard(store.StreamRef{Type: "cart", ID: "a"}), tokens.End(t, out[0].GetToken()))
	sb, eb := g.stamp(g.shard(store.StreamRef{Type: "cart", ID: "b"}), tokens.End(t, out[1].GetToken()))
	if ea != nil || eb != nil || sa.TransactionVersion != sb.TransactionVersion || sa.UserVersion != 1 || sb.UserVersion != 4 {
		t.Fatal(sa, sb, ea, eb)
	}
	peer, e := openCart("/tmp/4500.cluster", "packet", "packet")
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

func sentDecision(g *gateway, id, key string, expected uint64, n int) *v.CommitDecisionRequest {
	r := decision(id, key, expected, n)
	at := g.position(0, []byte{9: 1, 11: 0})
	r.SetEffect(v.EffectSource_builder{Position: at, ProcessingId: "sender"}.Build())
	return r
}

// TestPacketWithARepeatedEffect repeats effects on other streams, together with
// commands on the streams where they were decided. Every member gets its answer
// from the one transaction.
func TestPacketWithARepeatedEffect(t *testing.T) {
	fdbtest.RequireClusters(t)
	for name, indexed := range map[string]bool{"with an index": true, "without an index": false} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			domain := fmt.Sprint("packet-effect-", indexed)
			g, err := openCart("/tmp/4500.cluster", domain, domain)
			if err != nil {
				t.Fatal(err)
			}
			if !indexed {
				g.index = nil
			}
			first, errs := g.commitPacket(ctx, []*v.CommitDecisionRequest{sentDecision(g, "a", "one", 0, 1), sentDecision(g, "b", "two", 0, 1), decision("w", "before", 0, 1)})
			for i, err := range errs {
				if err != nil || first[i].GetReplayed() {
					t.Fatal(first, errs)
				}
			}
			var timed timing
			// "x" is new, and "w" is not.
			out, errs := g.commitPacket(withTiming(ctx, &timed), []*v.CommitDecisionRequest{
				decision("a", "three", 1, 2), decision("b", "four", 1, 1), sentDecision(g, "x", "one", 0, 1), sentDecision(g, "w", "two", 1, 1), sentDecision(g, "y", "five", 0, 1),
			})
			for i, want := range []bool{false, false, true, true, false} {
				if errs[i] != nil || out[i].GetReplayed() != want || out[i].HasAdopted() != want {
					t.Errorf("member %d = %v, %v, want the outcome of an earlier command: %v", i, out[i], errs[i], want)
				}
			}
			if timed.split {
				t.Error("the members committed one by one")
			}
			for i, n := range map[int]int{2: 0, 3: 1} {
				if out[i].GetToken() != first[n].GetToken() {
					t.Errorf("member %d has the token %q, want that of the first command", i, out[i].GetToken())
				}
			}
		})
	}
}

func TestRecovery(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	clk := newTestClock(time.Now())
	reopen := func() *gateway {
		g, e := openCart("/tmp/4501.cluster", "delivery", "delivery")
		if e != nil {
			t.Fatal(e)
		}
		g.setClock(clk.Now)
		return g
	}
	g := reopen()
	db, e := pgxpool.New(ctx, "host=/var/run/postgresql user=postgres dbname=postgres")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	r, e := history.Open(ctx, db, g.source, g.compactPosition)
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
	if e = g.Audit(ctx); e != nil {
		t.Fatal(e)
	}
	const reader = "copy"
	ack := func(p *v.PullResponse) *v.AckRequest {
		return v.AckRequest_builder{Subscriber: "copy", GrantId: p.GetGrantId()}.Build()
	}
	p, e := pullGrant(ctx, g, reader)
	if e != nil || len(p.GetRecords()) != 256 {
		t.Fatal(e, len(p.GetRecords()))
	}
	if e = r.Save(ctx, p.GetRecords()); e != nil {
		t.Fatal(e)
	}
	passed := func(want v.PassedResponse_Status) {
		t.Helper()
		got, e := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "copy", Token: first.GetToken()}.Build())
		if e != nil || got.GetStatus() != want {
			t.Fatal(got, e)
		}
	}
	passed(v.PassedResponse_STATUS_WAITING)
	clk.Add(lease + 2*skew)
	g = reopen()
	q, e := pullGrant(ctx, g, reader)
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
	g.attachReplica(r)
	bad := proto.CloneOf(q)
	bad.GetRecords()[0].GetEvent().SetData([]byte("conflicting copy"))
	if _, e = g.copyAndAdvance(ctx, "copy", bad); e == nil {
		t.Fatal("copy conflict accepted")
	}
	passed(v.PassedResponse_STATUS_WAITING)
	next, e := g.copyAndAdvance(ctx, "copy", q)
	if e != nil || len(next.GetRecords()) != 1 || next.GetRecords()[0].GetVersion() != 257 {
		t.Fatal(next, e)
	}
	passed(v.PassedResponse_STATUS_PASSED)
	if _, e = g.copyAndAdvance(ctx, "copy", next); e != nil {
		t.Fatal(e)
	}
	if rows, err := r.Load(ctx, store.StreamRef{Type: "cart", ID: "cart"}, 0, 257); err != nil || len(rows) != 257 {
		t.Fatal(len(rows), err)
	}

	page, e := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "cart", AfterVersion: 255}.Build())
	if e != nil || len(page.GetRecords()) != 2 || page.GetRecords()[0].GetPosition() != tokens.End(t, first.GetToken()) {
		t.Fatal(page, e)
	}
}

func TestRecentEvents(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openCart("/tmp/4500.cluster", "recent", "recent")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("one", "add", 0, 1)); err != nil {
		t.Fatal(err)
	}
	g.tail = new(recentEvents)
	read := func(t *testing.T) *v.ClusterRecord {
		t.Helper()
		page, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "one"}.Build())
		if err != nil || len(page.GetRecords()) != 1 {
			t.Fatalf("ReadHistory = %v, %v", page, err)
		}
		return page.GetRecords()[0]
	}
	want := read(t)
	g.tail.put(proto.CloneOf(want))
	got := read(t)
	if !proto.Equal(got, want) || g.tail.hits.Load() != 1 {
		t.Fatalf("read = %v, hits = %d, want the cached record", got, g.tail.hits.Load())
	}
	got.GetEvent().SetData([]byte("changed by reader"))
	if again := read(t); !proto.Equal(again, want) || g.tail.hits.Load() != 2 {
		t.Fatalf("second read = %v, want an independent copy", again)
	}

	for _, tc := range []struct {
		name   string
		change func(*v.ClusterRecord)
	}{
		{"type", func(r *v.ClusterRecord) { r.SetStreamType("task") }},
		{"id", func(r *v.ClusterRecord) { r.SetStreamId("two") }},
		{"version", func(r *v.ClusterRecord) { r.SetVersion(2) }},
		{"position", func(r *v.ClusterRecord) { r.SetPosition("stale") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Force a collision in the requested slot regardless of the hash.
			other := proto.CloneOf(want)
			tc.change(other)
			g.tail.slot(streamRef(want)).Store(other)
			before := g.tail.hits.Load()
			if got := read(t); !proto.Equal(got, want) || g.tail.hits.Load() != before {
				t.Fatalf("read = %v, want a cache miss and the original log record", got)
			}
		})
	}
}

// TestIndependentBindings shows the limit of database-local ownership.
func TestIndependentBindings(t *testing.T) {
	fdbtest.RequireClusters(t)
	for _, path := range []string{"/tmp/4500.cluster", "/tmp/4501.cluster"} {
		g, err := openCart(path, "duplicated", "duplicated")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = g.CommitDecision(t.Context(), decision("same", "same", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConcurrentReplay(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, e := openCart("/tmp/4500.cluster", "replay", "replay")
	if e != nil {
		t.Fatal(e)
	}
	c := g.client()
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
	page, e := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "shared"}.Build())
	if e != nil || len(page.GetRecords()) != 18 || page.GetRecords()[0].GetPosition() != tokens.End(t, token) {
		t.Fatal(e, page)
	}
	for i, r := range page.GetRecords() {
		if r.GetVersion() != uint64(i+1) {
			t.Fatal(i, r)
		}
	}
}

func TestSourceScope(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	db, e := pgxpool.New(ctx, "host=/var/run/postgresql user=postgres dbname=postgres")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var first *v.PullResponse
	for i, path := range []string{"/tmp/4500.cluster", "/tmp/4501.cluster"} {
		name := "shop" + strconv.Itoa(i)
		g, e := openCart(path, name, name)
		if e != nil {
			t.Fatal(e)
		}
		r, e := history.Open(ctx, db, name, g.compactPosition)
		if e != nil {
			t.Fatal(e)
		}
		g.attachReplica(r)
		if _, e = g.CommitDecision(ctx, decision("same", "same", 0, 1)); e != nil {
			t.Fatal(e)
		}
		if e = g.Audit(ctx); e != nil {
			t.Fatal(e)
		}
		p, e := pullGrant(ctx, g, "copy")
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
			if rows, err := r.Load(ctx, store.StreamRef{Type: "cart", ID: "same"}, 0, 1); err != nil || len(rows) != 0 {
				t.Fatal("checking for foreign history", rows, err)
			}
		}
		if _, e = g.copyAndAdvance(ctx, "copy", p); e != nil {
			t.Fatal(e)
		}
		if rows, err := r.Load(ctx, store.StreamRef{Type: "cart", ID: "same"}, 0, 1); err != nil || !proto.Equal(rows[1], p.GetRecords()[0]) {
			t.Fatal(rows, err)
		}
	}
}

func TestAuditRenewal(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openGateway("/tmp/4500.cluster", "renew", "renew", 2)
	if err != nil {
		t.Fatal(err)
	}
	clk := newTestClock(time.Now())
	g.setClock(clk.Now)
	c := g.client()
	out, err := c.CommitDecision(ctx, decision("order", "write", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	req := v.PassedRequest_builder{Subscriber: "reader", Token: out.GetToken()}.Build()
	if passed, err := c.Passed(ctx, req); err != nil || passed.GetStatus() != v.PassedResponse_STATUS_WAITING {
		t.Fatal(passed, err)
	}
	clk.Add(auditLifetime + time.Second)
	page, err := pullGrant(ctx, c, "reader")
	if err != nil || len(page.GetRecords()) != 1 {
		t.Fatal(page, err)
	}
	if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "reader", GrantId: page.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	clk.Add(auditLifetime + time.Second)
	if passed, err := c.Passed(ctx, req); err != nil || passed.GetStatus() != v.PassedResponse_STATUS_PASSED {
		t.Fatal(passed, err)
	}
}

// After a restart, any of these calls can come before the first pull. Clearing
// the steps of acknowledged events starts with PassedEvent.
func TestFirstCallRenewsTheAudit(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	name := rand.Text()
	clk := newTestClock(time.Now())
	restart := func() *client {
		t.Helper()
		g, err := openGateway("/tmp/4500.cluster", name, name, 1)
		if err != nil {
			t.Fatal(err)
		}
		g.setClock(clk.Now)
		return g.client()
	}
	c := restart()
	out, err := c.CommitDecision(ctx, decision("order", "write", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	page, err := pullGrant(ctx, c, "reader")
	if err != nil || len(page.GetRecords()) != 1 {
		t.Fatal(page, err)
	}
	if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "reader", GrantId: page.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	position := tokens.End(t, out.GetToken())
	calls := map[string]func(c *client) (bool, error){
		"PassedEvent": func(c *client) (bool, error) {
			p, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "reader", Position: position}.Build())
			return p.GetPassed(), err
		},
		"Passed": func(c *client) (bool, error) {
			p, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "reader", Token: out.GetToken()}.Build())
			return p.GetStatus() == v.PassedResponse_STATUS_PASSED, err
		},
		"CaptureReplay": func(c *client) (bool, error) {
			r, err := c.CaptureReplay(ctx, &v.CaptureReplayRequest{})
			return len(r.GetCuts()) == 1, err
		},
		"ReadReplay": func(c *client) (bool, error) {
			r, err := c.ReadReplay(ctx, v.ReadReplayRequest_builder{Source: name, EndPosition: position}.Build())
			return len(r.GetRecords()) == 1, err
		},
	}
	for call, first := range calls {
		clk.Add(auditLifetime + time.Second)
		if ok, err := first(restart()); err != nil || !ok {
			t.Errorf("%s as the first call = %v, %v", call, ok, err)
		}
	}
	// An audit that fails lets none of them answer.
	if _, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(c.key(0, "counter"), []byte("corrupt"))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	for call, first := range calls {
		clk.Add(auditLifetime + time.Second)
		if ok, err := first(restart()); connect.CodeOf(err) != connect.CodeDataLoss || ok {
			t.Errorf("%s after a failed audit = %v, %v, want DataLoss", call, ok, err)
		}
	}
}

func TestTypedPacket(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	open := func() *gateway {
		g, e := openGateway("/tmp/4500.cluster", "typed-packet", "packet-source", 1)
		if e != nil {
			t.Fatal(e)
		}
		return g
	}
	g := open()
	a, b := decision("same", "key", 0, 2), decision("same", "key", 0, 3)
	b.SetStreamType("task")
	b.SetPayload([]byte("different"))
	out, errs := g.commitPacket(ctx, []*v.CommitDecisionRequest{a, b})
	if errs[0] != nil || errs[1] != nil {
		t.Fatal(errs)
	}
	sa, ea := g.stamp(0, tokens.End(t, out[0].GetToken()))
	sb, eb := g.stamp(0, tokens.End(t, out[1].GetToken()))
	if ea != nil || eb != nil || sa.TransactionVersion != sb.TransactionVersion || sa.UserVersion != 1 || sb.UserVersion != 4 {
		t.Fatal(sa, sb, ea, eb)
	}
	peer := open()
	if err := peer.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	const reader = "reader"
	page, e := pullGrant(ctx, peer, reader)
	if e != nil || len(page.GetRecords()) != 5 {
		t.Fatal(page, e)
	}
	db, e := pgxpool.New(ctx, "host=/var/run/postgresql user=postgres dbname=postgres")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	replica, e := history.Open(ctx, db, g.source, g.compactPosition)
	if e != nil {
		t.Fatal(e)
	}
	peer.attachReplica(replica)
	if _, e = peer.copyAndAdvance(ctx, "reader", page); e != nil {
		t.Fatal(e)
	}
	offset := 0
	for i, cmd := range []*v.CommitDecisionRequest{a, b} {
		ref := streamRef(cmd)
		records, err := replica.Load(ctx, ref, 0, 5)
		if err != nil || len(records) != len(cmd.GetEvents()) {
			t.Fatal(ref, records, err)
		}
		for j := range cmd.GetEvents() {
			rec := page.GetRecords()[offset]
			offset++
			if streamRef(rec) != ref || rec.GetVersion() != uint64(j+1) || !proto.Equal(rec, records[rec.GetVersion()]) {
				t.Fatal(i, j, rec)
			}
		}
		got, e := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "reader", Token: out[i].GetToken()}.Build())
		if e != nil || got.GetStatus() != v.PassedResponse_STATUS_PASSED {
			t.Fatal(got, e)
		}
	}
	if p, e := pullGrant(ctx, open(), reader); e != nil || p.GetGrantId() != "" {
		t.Fatal(p, e)
	}
	// Replace only the task directory with the cart's head. The log is intact.
	if _, e = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(g.streamKey("head", streamRef(b)), tx.Get(g.streamKey("head", streamRef(a))).MustGet())
		return nil, nil
	}); e != nil {
		t.Fatal(e)
	}
	if e = peer.Audit(ctx); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("foreign head accepted", e)
	}
	if _, e = pullGrant(ctx, open(), reader); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("audit halt lost", e)
	}
	if e = open().Check(ctx); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("Check did not surface audit halt", e)
	}
	if _, e = open().CommitDecision(ctx, decision("after-halt", "key", 0, 1)); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("CommitDecision did not surface audit halt", e)
	}
}

func TestShardBoundary(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	for _, n := range []int{-1, 0, 257} {
		if _, e := openGateway(file, "bounds", "bounds", n); e == nil {
			t.Fatal(n)
		}
	}
	g, e := openGateway(file, "bounds", "bounds", 256)
	if e != nil {
		t.Fatal(e)
	}
	ctx := t.Context()
	bad := decision("same", "key", 0, 1)
	bad.SetStreamType("bad\x00type")
	if _, e = g.client().CommitDecision(ctx, bad); connect.CodeOf(e) != connect.CodeInvalidArgument {
		t.Fatal(e)
	}
	for _, j := range []int{0, 255} {
		var ref store.StreamRef
		for i := 0; i < 10000; i++ {
			ref = store.StreamRef{Type: "cart", ID: strconv.Itoa(i)}
			if g.shard(ref) == j {
				break
			}
		}
		out, e := g.CommitDecision(ctx, decision(ref.ID, "key", 0, 1))
		if e != nil {
			t.Fatal(e)
		}
		if _, e = g.stamp(j, tokens.End(t, out.GetToken())); e != nil {
			t.Fatal(j, e)
		}
	}
	if e = g.Audit(ctx); e != nil {
		t.Fatal(e)
	}
	for _, j := range []int{255, 0} {
		d, e := g.pullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "reader", MaxParked: 0}.Build(), j)
		p := d.GetGrant()
		if e != nil || len(p.GetRecords()) != 1 || g.shard(streamRef(p.GetRecords()[0])) != j {
			t.Fatal(j, p, e)
		}
		if _, e = g.Ack(ctx, v.AckRequest_builder{Subscriber: "reader", GrantId: p.GetGrantId()}.Build()); e != nil {
			t.Fatal(e)
		}
	}
}

func TestCommitDecisionContextAndValidation(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openCart("/tmp/4500.cluster", "ctx-val", "ctx-val")
	if err != nil {
		t.Fatal(err)
	}
	c := g.client()

	// Pre-canceled context returns immediately.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.CommitDecision(canceled, decision("pre-cancel", "k1", 0, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled CommitDecision = %v, want context.Canceled", err)
	}

	// Wrapped fdb.Error is mapped to CodeUnavailable via errors.As.
	_, err = run(ctx, func(fn func(struct{}) (any, error)) (any, error) {
		return nil, fmt.Errorf("wrapped: %w", fdb.Error{Code: 1020})
	}, func(struct{}) (*struct{}, error) {
		return &struct{}{}, nil
	})
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("wrapped fdb.Error code = %v, want CodeUnavailable", connect.CodeOf(err))
	}

	// Event exceeding maxValue when accounting for the 32-byte SHA-256 prefix is rejected.
	big := v.CommitDecisionRequest_builder{
		StreamType: "cart", StreamId: "big-stream", Command: "add", CommandId: "big-1",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: make([]byte, maxValue-24)}.Build()},
	}.Build()
	if _, err := g.CommitDecision(ctx, big); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("oversized event = %v, want InvalidArgument", err)
	}

	// Invalid caused_by is rejected before staging.
	badCause := decision("cause-stream", "k2", 0, 1)
	for _, bad := range []string{"not-an-event-key", "1:1", "s1..aA"} {
		badCause.SetCausedBy(bad)
		if _, err := g.CommitDecision(ctx, badCause); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid caused_by %q = %v, want InvalidArgument", bad, err)
		}
	}
	badCause.SetCausedBy(store.Position{Source: "remote", Epoch: "elsewhere", Shard: store.MaxShards - 1, Key: "any key"}.String())
	if _, err := g.CommitDecision(ctx, badCause); err != nil {
		t.Fatalf("opaque caused_by: %v", err)
	}
}

func TestAuditIncrementalMonotonicAndHalt(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Microsecond)
	clk := newTestClock(base)
	open := func() *gateway {
		g, err := openGateway("/tmp/4501.cluster", "inc-audit", "inc-audit", 2)
		if err != nil {
			t.Fatal(err)
		}
		g.setClock(clk.Now)
		return g
	}
	g := open()
	if err := g.Check(ctx); err != nil {
		t.Fatalf("Check on fresh cell = %v", err)
	}

	var lastTok string
	for i := range 5 {
		out, err := g.CommitDecision(ctx, decision("s1", fmt.Sprintf("k-%d", i), uint64(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		lastTok = out.GetToken()
	}
	exp1, err := g.auditIncremental(ctx)
	if err != nil {
		t.Fatalf("first incremental audit = %v", err)
	}
	j := g.shard(store.StreamRef{Type: "cart", ID: "s1"})
	cutCount, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		n, _, e := decodeAuditCut(tx.Get(g.auditShardKey(j)).MustGet())
		return n, e
	})
	if err != nil || cutCount.(uint64) != 5 {
		t.Fatalf("audit_cut after 5 events = %v, %v; want 5", cutCount, err)
	}

	// A slower client with an earlier clock must not roll back the published audit expiry.
	slower := open()
	slower.setClock(func() time.Time { return base.Add(-30 * time.Second) })
	if _, err := slower.auditIncremental(ctx); err != nil {
		t.Fatalf("slower incremental audit = %v", err)
	}
	rawExp, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.Get(g.auditKey()).MustGet(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := g.auditIn(rawExp.([]byte)); err != nil || got.until != exp1.UnixNano() {
		t.Fatalf("audit expiry rolled back: got %v, %v, want %d", got, err, exp1.UnixNano())
	}

	// Appending more events advances the watermark incrementally.
	for i := 5; i < 8; i++ {
		out, err := g.CommitDecision(ctx, decision("s1", fmt.Sprintf("k-%d", i), uint64(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		lastTok = out.GetToken()
	}
	clk.Set(base.Add(10 * time.Second))
	if _, err := g.auditIncremental(ctx); err != nil {
		t.Fatalf("second incremental audit = %v", err)
	}
	cutCount, err = g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		n, _, e := decodeAuditCut(tx.Get(g.auditShardKey(j)).MustGet())
		return n, e
	})
	if err != nil || cutCount.(uint64) != 8 {
		t.Fatalf("audit_cut after 8 events = %v, %v; want 8", cutCount, err)
	}

	// A corrupt subscriber lane is isolated to that subscriber without halting cell-wide writes.
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(g.key(j, "lane", "broken"), encodeLane(lane{Checkpoint: 999, Generation: 1, Position: "bad"}))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.auditIncremental(ctx); err != nil {
		t.Fatalf("audit with corrupt subscriber lane = %v, want isolated lane halt without cell halt", err)
	}
	if _, err := pullGrant(ctx, g, "broken"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Pull on halted subscriber lane = %v, want DataLoss", err)
	}
	if _, err := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "broken", Token: lastTok}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Passed on halted subscriber lane = %v, want DataLoss", err)
	}
	if err := g.Check(ctx); err != nil {
		t.Fatalf("Check after single-lane halt = %v, want healthy cell", err)
	}
	if p, err := pullGrant(ctx, g, "healthy"); err != nil || len(p.GetRecords()) == 0 {
		t.Fatalf("healthy subscriber Pull after broken-lane halt = %v, %v", p, err)
	}
	if _, err := g.CommitDecision(ctx, decision("s2", "after-lane-halt", 0, 1)); err != nil {
		t.Fatalf("CommitDecision after single-lane halt = %v, want success", err)
	}

	// Corrupting the shard log itself triggers cell-wide audit halt and blocks Check and CommitDecision.
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		s, e := g.stamp(j, tokens.End(t, lastTok))
		if e != nil {
			return nil, e
		}
		tx.Set(g.key(j, "log", s), []byte("corrupted-log-row"))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.auditIncremental(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("corrupt log audit = %v, want DataLoss", err)
	}
	if err := g.Check(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Check after cell halt = %v, want DataLoss", err)
	}
	if _, err := g.CommitDecision(ctx, decision("s2", "after-halt", 1, 1)); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("CommitDecision after cell halt = %v, want DataLoss", err)
	}
	c := g.client()
	if _, err := c.CommitDecision(ctx, decision("s3", "after-halt-client", 0, 1)); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Client.CommitDecision after cell halt = %v, want DataLoss", err)
	}
}

func TestHistoryReverseRenewAndReplay(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Microsecond)
	clk := newTestClock(base)
	g, err := openGateway("/tmp/4500.cluster", "enh-238", "enh-238", 2)
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	c := g.client()

	for i := range 5 {
		if _, err := c.CommitDecision(ctx, decision("h1", fmt.Sprintf("k-%d", i), uint64(i), 1)); err != nil {
			t.Fatal(err)
		}
	}
	taskReq := decision("t1", "tk-0", 0, 2)
	taskReq.SetStreamType("task")
	if _, err := c.CommitDecision(ctx, taskReq); err != nil {
		t.Fatal(err)
	}

	// Ascending & reverse ReadStreamPage pagination with More flags.
	asc, err := c.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "h1", AfterVersion: 1, Limit: 2}.Build())
	if err != nil || len(asc.GetRecords()) != 2 || !asc.GetMore() || asc.GetRecords()[0].GetVersion() != 2 || asc.GetRecords()[1].GetVersion() != 3 {
		t.Fatalf("asc ReadStreamPage = %v, %v", asc, err)
	}
	rev1, err := c.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "h1", Limit: 2, Reverse: true}.Build())
	if err != nil || len(rev1.GetRecords()) != 2 || !rev1.GetMore() || rev1.GetRecords()[0].GetVersion() != 5 || rev1.GetRecords()[1].GetVersion() != 4 {
		t.Fatalf("rev1 ReadStreamPage = %v, %v", rev1, err)
	}
	rev2, err := c.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "h1", BeforeVersion: 4, Limit: 2, Reverse: true}.Build())
	if err != nil || len(rev2.GetRecords()) != 2 || !rev2.GetMore() || rev2.GetRecords()[0].GetVersion() != 3 || rev2.GetRecords()[1].GetVersion() != 2 {
		t.Fatalf("rev2 ReadStreamPage = %v, %v", rev2, err)
	}
	rev3, err := c.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "h1", BeforeVersion: 2, Limit: 2, Reverse: true}.Build())
	if err != nil || len(rev3.GetRecords()) != 1 || rev3.GetMore() || rev3.GetRecords()[0].GetVersion() != 1 {
		t.Fatalf("rev3 ReadStreamPage = %v, %v", rev3, err)
	}

	// Pull, renew grant before expiry (grant ID stays immutable and renewal is idempotent),
	// advance past original expiry, and Ack with the same grant ID.
	pulled, err := pullGrant(ctx, c, "slow")
	if err != nil || pulled.GetGrantId() == "" {
		t.Fatalf("Pull = %v, %v", pulled, err)
	}
	clk.Set(base.Add(lease / 2))
	renewed, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "slow", GrantId: pulled.GetGrantId()}.Build())
	if err != nil || renewed.GetGrantId() != pulled.GetGrantId() {
		t.Fatalf("RenewGrant = %v, %v (want immutable grant ID %q)", renewed, err, pulled.GetGrantId())
	}
	// Repeating RenewGrant with the same grant ID (simulating retry after commit_unknown) succeeds idempotently.
	if renewed2, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "slow", GrantId: pulled.GetGrantId()}.Build()); err != nil || renewed2.GetGrantId() != pulled.GetGrantId() {
		t.Fatalf("idempotent RenewGrant = %v, %v", renewed2, err)
	}
	clk.Set(base.Add(lease + skew))
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "slow", GrantId: pulled.GetGrantId()}.Build()); err != nil {
		t.Fatalf("Ack with renewed grant = %v", err)
	}
	if _, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "slow", GrantId: pulled.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("RenewGrant after Ack = %v, want Aborted", err)
	}

	// CaptureReplay + ReadReplay scoped to "cart" returns only the 5 cart events even with "task" on the same cell.
	capRes, err := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{StreamType: "cart"}.Build())
	if err != nil || len(capRes.GetCuts()) == 0 {
		t.Fatalf("CaptureReplay = %v, %v", capRes, err)
	}
	var cartVersions []uint64
	for _, cut := range capRes.GetCuts() {
		after := ""
		for {
			page, err := c.ReadReplay(ctx, v.ReadReplayRequest_builder{
				StreamType:    "cart",
				Source:        cut.GetSource(),
				Shard:         cut.GetShard(),
				AfterPosition: after,
				EndPosition:   cut.GetEndPosition(),
				Limit:         2,
			}.Build())
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range page.GetRecords() {
				if rec.GetStreamType() != "cart" {
					t.Fatalf("unexpected stream type in cart replay: %s", rec.GetStreamType())
				}
				cartVersions = append(cartVersions, rec.GetVersion())
			}
			if page.GetDone() {
				break
			}
			after = page.GetNextPosition()
		}
	}
	if len(cartVersions) != 5 {
		t.Fatalf("replayed cart events = %v, want 5", cartVersions)
	}
}

func TestSnapshotPersistence(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openGateway("/tmp/4501.cluster", "snap-238", "snap-238", 2)
	if err != nil {
		t.Fatal(err)
	}
	c := g.client()

	// Commit 40 events (> pageSize 32) with snapshot persisted at version 35.
	for i := range 40 {
		req := decision("snap-stream", fmt.Sprintf("k-%d", i), uint64(i), 1)
		if i+1 == 35 {
			req.SetSnapshot(v.StreamSnapshot_builder{StateVersion: "v1", Version: 35, Data: []byte("snap-35")}.Build())
		}
		if _, err := c.CommitDecision(ctx, req); err != nil {
			t.Fatal(err)
		}
	}

	// Cold ReadHistory with snapshot_state_version returns snapshot@35 + 5 tail events in 1 RPC.
	res, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{
		StreamType: "cart", StreamId: "snap-stream", SnapshotStateVersion: "v1",
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if res.GetThroughVersion() != 40 || !res.HasSnapshot() || res.GetSnapshot().GetVersion() != 35 || string(res.GetSnapshot().GetData()) != "snap-35" {
		t.Fatalf("FDB snapshot ReadHistory = through=%d snap=%v", res.GetThroughVersion(), res.GetSnapshot())
	}
	if len(res.GetRecords()) != 5 || res.GetRecords()[0].GetVersion() != 36 || res.GetRecords()[4].GetVersion() != 40 {
		t.Fatalf("FDB tail records = %d", len(res.GetRecords()))
	}

	// LookupDecision miss with history_after_version=0 also returns snapshot@35 + tail.
	zero := uint64(0)
	lookup, err := c.LookupDecision(ctx, v.LookupDecisionRequest_builder{
		StreamType: "cart", StreamId: "snap-stream", Command: "add", CommandId: "unseen",
		HistoryAfterVersion: &zero, SnapshotStateVersion: "v1",
	}.Build())
	if err != nil || !lookup.HasHistory() || !lookup.GetHistory().HasSnapshot() || lookup.GetHistory().GetSnapshot().GetVersion() != 35 || len(lookup.GetHistory().GetRecords()) != 5 {
		t.Fatalf("FDB LookupDecision snapshot = %v, %v", lookup, err)
	}

	// Oversized snapshot (> maxValue and even > 1 MiB) is skipped without failing or wedging the stream.
	bigSnap := decision("snap-stream", "k-big", 40, 1)
	bigSnap.SetSnapshot(v.StreamSnapshot_builder{StateVersion: "v1", Version: 41, Data: make([]byte, maxValue)}.Build())
	if _, err := c.CommitDecision(ctx, bigSnap); err != nil {
		t.Fatalf("CommitDecision with oversized snapshot = %v", err)
	}
	hugeSnap := decision("snap-stream", "k-huge", 41, 1)
	hugeSnap.SetSnapshot(v.StreamSnapshot_builder{StateVersion: "v1", Version: 42, Data: make([]byte, 1500<<10)}.Build())
	if _, err := c.CommitDecision(ctx, hugeSnap); err != nil {
		t.Fatalf("CommitDecision with >1MiB snapshot = %v", err)
	}
	res2, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{
		StreamType: "cart", StreamId: "snap-stream", SnapshotStateVersion: "v1",
	}.Build())
	if err != nil || !res2.HasSnapshot() || res2.GetSnapshot().GetVersion() != 35 || len(res2.GetRecords()) != 7 {
		t.Fatalf("after oversized snapshots, expected snap@35 + 7 tail, got snap=%v tail=%d err=%v", res2.GetSnapshot(), len(res2.GetRecords()), err)
	}
}

func TestOutcomeRetentionAndPurge(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Second)
	clk := newTestClock(base)

	// 1. Default retention=0: explicit outcomes stay forever, ephemeral outcomes expire after 1h and get purged across shards.
	g, err := openGateway("/tmp/4500.cluster", "ret-default", "ret-default", 8)
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)

	expReq := decision("s1", "explicit-1", 0, 1)
	if _, err := g.CommitDecision(ctx, expReq); err != nil {
		t.Fatal(err)
	}
	ephReq := decision("s1", "generated/ephemeral-1", 1, 1)
	ephReq.SetEphemeralOutcome(true)
	if _, err := g.CommitDecision(ctx, ephReq); err != nil {
		t.Fatal(err)
	}
	// Commit additional ephemeral outcomes spread across multiple shards.
	for i := range 12 {
		req := decision(fmt.Sprintf("shard-s-%d", i), fmt.Sprintf("generated/e-%d", i), 0, 1)
		req.SetEphemeralOutcome(true)
		if _, err := g.CommitDecision(ctx, req); err != nil {
			t.Fatal(err)
		}
	}

	// Within 1h: both replay and purge deletes nothing.
	clk.Set(base.Add(30 * time.Minute))
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 0 {
		t.Fatalf("PurgeExpiredOutcomes before expiry = %d, %v; want 0", n, err)
	}
	if out, err := g.CommitDecision(ctx, ephReq); err != nil || !out.GetReplayed() {
		t.Fatalf("ephemeral replay before 1h = %v, %v; want replayed", out, err)
	}

	// Past 1h: all 13 ephemeral outcomes across all shards expire and get purged;
	// explicit outcome remains intact and still replays.
	clk.Set(base.Add(time.Hour + time.Second))
	if lk, err := g.LookupDecision(ctx, v.LookupDecisionRequest_builder{
		StreamType: "cart", StreamId: "s1", Command: "add", CommandId: "generated/ephemeral-1", Payload: []byte("generated/ephemeral-1"),
	}.Build()); err != nil || lk.HasOutcome() {
		t.Fatalf("LookupDecision on expired ephemeral = %v, %v; want absent", lk, err)
	}
	// The clock of another process may still be before the expiry.
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 0 {
		t.Fatalf("PurgeExpiredOutcomes just after 1h = %d, %v; want 0", n, err)
	}
	clk.Set(base.Add(time.Hour + cellatomic.ClockSkew + time.Second))
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 13 {
		t.Fatalf("PurgeExpiredOutcomes after 1h = %d, %v; want 13", n, err)
	}
	if raw, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.Get(g.streamKey("outcome", store.StreamRef{Type: "cart", ID: "s1"}, "generated/ephemeral-1")).MustGet(), nil
	}); err != nil || raw.([]byte) != nil {
		t.Fatalf("ephemeral outcome key still exists after purge: %v, %v", raw, err)
	}
	if out, err := g.CommitDecision(ctx, expReq); err != nil || !out.GetReplayed() {
		t.Fatalf("explicit outcome after ephemeral purge = %v, %v; want replayed", out, err)
	}

	// 2. Explicit retention=10m: outcome expires, can be reused with a new payload, and purging
	// the old expiry index entry must NOT delete the newer reused outcome.
	clk.Set(base)
	g2, err := openGatewayWithOptions("/tmp/4501.cluster", "ret-explicit", "ret-explicit", 2, WithOutcomeRetention(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	g2.setClock(clk.Now)

	first := decision("s2", "cmd-reuse", 0, 1)
	if _, err := g2.CommitDecision(ctx, first); err != nil {
		t.Fatal(err)
	}
	// Advance past 10m WITHOUT purging yet, and reuse "cmd-reuse" with a new payload & expected version 1.
	clk.Set(base.Add(10*time.Minute + cellatomic.ClockSkew + time.Second))
	second := decision("s2", "cmd-reuse", 1, 1)
	second.SetPayload([]byte("new-payload"))
	out2, err := g2.CommitDecision(ctx, second)
	if err != nil || out2.GetReplayed() || out2.GetVersion() != 2 {
		t.Fatalf("reused expired command = %v, %v; want fresh version 2", out2, err)
	}
	// Now purge cleans the stale 10m index entry, while keeping the live outcome intact!
	if n, err := g2.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 1 {
		t.Fatalf("purge stale index entry = %d, %v; want 1", n, err)
	}
	if replay2, err := g2.CommitDecision(ctx, second); err != nil || !replay2.GetReplayed() || replay2.GetVersion() != 2 {
		t.Fatalf("live reused outcome after stale purge = %v, %v; want replayed version 2", replay2, err)
	}
	// Advance past its expiry and verify the newer outcome is purged cleanly.
	clk.Set(base.Add(20*time.Minute + 2*cellatomic.ClockSkew + 2*time.Second))
	if n, err := g2.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 1 {
		t.Fatalf("purge second outcome = %d, %v; want 1", n, err)
	}
	if raw, err := g2.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.Get(g2.streamKey("outcome", store.StreamRef{Type: "cart", ID: "s2"}, "cmd-reuse")).MustGet(), nil
	}); err != nil || raw.([]byte) != nil {
		t.Fatalf("expired explicit outcome key still exists after purge: %v, %v", raw, err)
	}
}

// The outcome of an effect of no subscriber in the Cell expires like others. It
// and its index entry are on the shard of the effect.
func TestPurgeOfEffects(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Second)
	clk := newTestClock(base)
	g, err := openGatewayWithOptions("/tmp/4501.cluster", "ret-effect", "ret-effect", 8, WithOutcomeRetention(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	count := func(kind string) (n int) {
		t.Helper()
		for j := range g.shards {
			if _, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
				n += len(tx.GetRange(tupleChildren(g.key(j, kind)), fdb.RangeOptions{}).GetSliceOrPanic())
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		return n
	}
	const effects = 12
	for i := range effects {
		r := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{sentDecision(g, fmt.Sprint("a", i), fmt.Sprint("effect", i), 0, i%2)}}.Build()
		if i%3 == 0 {
			r.SetDecisions(append(r.GetDecisions(), sentDecision(g, fmt.Sprint("b", i), fmt.Sprint("effect", i), 0, 1)))
		}
		if _, err := g.CommitAtomic(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	clk.Set(base.Add(10*time.Minute + time.Second))
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 0 || count("outcome") != effects {
		t.Fatalf("purged %d before every clock is past the expiry, %v, %d are left", n, err, count("outcome"))
	}
	clk.Set(base.Add(10*time.Minute + cellatomic.ClockSkew + time.Second))
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != effects || count("outcome") != effects || count("outcome_exp") != effects {
		t.Fatalf("the first look at %d, %v, left %d outcomes and %d entries", n, err, count("outcome"), count("outcome_exp"))
	}
	clk.Add(cellatomic.EffectRecheck)
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != effects || count("outcome") != 0 || count("outcome_exp") != 0 {
		t.Fatalf("purged %d, %v, and %d outcomes and %d entries are left", n, err, count("outcome"), count("outcome_exp"))
	}
}

// A damaged record of a request to another application stays for an operator, and
// holds up nothing else on its shard.
func TestPurgeBesideADamagedSend(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Second)
	clk := newTestClock(base)
	g, err := openGatewayWithOptions("/tmp/4501.cluster", "ret-damaged", "ret-damaged", 1, WithOutcomeRetention(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	damaged := sentDecision(g, "a", "damaged", 0, 0)
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(g.key(0, "state", cellstate.SentRecordKey(damaged.GetCommandId())), []byte("half of it"))
		_, err := g.begin(tx, v.CommitDecisionRequest_builder{Command: "pay", CommandId: damaged.GetCommandId(), Effect: damaged.GetEffect()}.Build(), 1)
		return nil, err
	}); err != nil {
		t.Fatal(err)
	}
	other := sentDecision(g, "b", "other", 0, 0)
	if _, err := g.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{other}}.Build()); err != nil {
		t.Fatal(err)
	}
	clk.Set(base.Add(10*time.Minute + cellatomic.ClockSkew + time.Second))
	for range 3 {
		if _, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil {
			t.Fatal(err)
		}
		clk.Add(cellatomic.EffectRecheck)
	}
	left := func(r *v.CommitDecisionRequest) bool {
		raw, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			return tx.Get(g.streamKey("outcome", cellatomic.Home(r, store.StreamRef{}), r.GetCommandId())).MustGet(), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw.([]byte) != nil
	}
	if !left(damaged) || left(other) {
		t.Errorf("the outcome of the damaged send is left = %v, and the other one = %v", left(damaged), left(other))
	}
}

// The outcome of an effect stays until its handler is done with the event,
// however long that takes.
func TestPurgeOfEffectsThatWait(t *testing.T) {
	c := openMailCell(t)
	ctx := t.Context()
	c.outcomeRetention = 10 * time.Minute
	base := time.Now().Truncate(time.Second)
	clk := newTestClock(base)
	c.setClock(clk.Now)

	events := map[string]*v.EffectSource{}
	source := func(name, typ, id string) {
		events[name] = v.EffectSource_builder{Position: c.store(typ, id, 0), ProcessingId: "mail-" + typ}.Build()
	}
	source("done", "cart", "a")
	c.drain()
	source("parked", "note", "b")
	c.settle(park)
	source("not delivered", "cart", "c")
	for name, at := range events {
		d := decision(name, name, 0, 0)
		d.SetEffect(at)
		d.SetRejection([]byte("no"))
		if _, err := c.CommitDecision(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	purge := func(looked int, left ...string) {
		t.Helper()
		if n, err := c.PurgeExpiredOutcomes(ctx, 0); err != nil || n != looked {
			t.Errorf("the purge looked at %d outcomes, %v, want %d", n, err, looked)
		}
		for name, at := range events {
			r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: name, Command: "add", CommandId: name, Payload: []byte(name), Effect: at}.Build()
			out, err := c.LookupDecision(ctx, r)
			if err != nil || out.HasOutcome() != slices.Contains(left, name) {
				t.Errorf("the outcome of the event that is %s = %v, %v, want it only for %v", name, out, err, left)
			}
		}
	}
	past := 10*time.Minute + cellatomic.ClockSkew + time.Second
	later := func() {
		clk.Set(base.Add(past))
		past += cellatomic.EffectRecheck
	}
	start := v.StartSubscriberRequest_builder{Subscriber: "other", Contract: v.GroupContract_builder{Revision: 1, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{ProcessingId: "other-cart", StreamType: "cart", EventUnion: "shop.v1.Event", Cases: []string{"added"}}.Build()}}.Build()}.Build()
	if _, err := c.other.StartSubscriber(ctx, start); err != nil {
		t.Fatal(err)
	}
	move := func(owner string) {
		c.raw(func(tx fdb.Transaction) { tx.Set(c.key(0, "processor", "mail-cart"), []byte(owner)) })
	}
	// A process without a grant can still have an attempt, so what is done stays
	// for the retention once more.
	later()
	purge(3, "done", "parked", "not delivered")
	purge(0, "done", "parked", "not delivered")
	later()
	purge(3, "parked", "not delivered")
	c.drain()
	later()
	purge(2, "parked", "not delivered")
	// The Action that gets the handler has not passed the event.
	move("other")
	later()
	purge(2, "parked", "not delivered")
	move("mail")
	later()
	purge(2, "parked", "not delivered")
	later()
	purge(2, "parked")
	c.pause(true)
	c.pause(false) // It retries the parked event.
	c.drain()
	later()
	purge(1, "parked")
	later()
	purge(1)
}

// TestOneRequestRunsOnceOnTwoClocks has a process whose clock is ahead remove
// expired outcomes, while one whose clock is behind may still get the request.
// The request may be sent for longer than both retain outcomes.
func TestOneRequestRunsOnceOnTwoClocks(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	const retention, window = 10 * time.Second, 2 * time.Minute
	for _, apart := range []time.Duration{0, 2 * time.Second, 20 * time.Second, cellatomic.ClockSkew} {
		t.Run(apart.String(), func(t *testing.T) {
			domain := "clocks-" + apart.String()
			slow, err := openGatewayWithOptions("/tmp/4500.cluster", domain, domain, 1, WithOutcomeRetention(retention))
			if err != nil {
				t.Fatal(err)
			}
			fast, err := openGatewayWithOptions("/tmp/4500.cluster", domain, domain, 1, WithOutcomeRetention(retention))
			if err != nil {
				t.Fatal(err)
			}
			base := time.Now().Truncate(time.Second)
			now := base
			slow.setClock(func() time.Time { return now })
			fast.setClock(func() time.Time { return now.Add(apart) })
			request := func(expected uint64) *v.CommitDecisionRequest {
				r := decision("a", "k", expected, 1)
				r.SetPrepared(true)
				r.SetDecideBefore(timestamppb.New(base.Add(window)))
				return r
			}
			if _, err := slow.CommitDecision(ctx, request(0)); err != nil {
				t.Fatal(err)
			}
			for now = base.Add(retention - 100*time.Millisecond); now.Before(base.Add(window + 3*cellatomic.ClockSkew)); now = now.Add(9 * time.Second) {
				if _, err := fast.PurgeExpiredOutcomes(ctx, 0); err != nil {
					t.Fatal(err)
				}
				for name, g := range map[string]*gateway{"slow": slow, "fast": fast} {
					// The App folds the stream again, so it expects version 1.
					if out, err := g.CommitDecision(ctx, request(1)); err == nil && !out.GetReplayed() {
						t.Fatalf("the %s process decided the request again %v after its time", name, now.Sub(base.Add(window)))
					}
				}
			}
			if n, err := fast.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 0 {
				t.Errorf("%d outcomes are left, %v", n, err)
			}
		})
	}
}

// TestAShorterRetentionKeepsWhatWasStored has a process with a longer retention
// record an outcome that one with a shorter retention reads and purges.
func TestAShorterRetentionKeepsWhatWasStored(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	open := func(retention time.Duration, now time.Time) *gateway {
		g, err := openGatewayWithOptions("/tmp/4500.cluster", "shorter-retention", "shorter-retention", 1, WithOutcomeRetention(retention))
		if err != nil {
			t.Fatal(err)
		}
		g.setClock(func() time.Time { return now })
		return g
	}
	start := time.Now().Truncate(time.Second)
	if _, err := open(time.Hour, start).CommitDecision(ctx, decision("a", "k", 0, 1)); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		after time.Duration
		kept  bool
	}{{50 * time.Minute, true}, {2 * time.Hour, false}} {
		g := open(10*time.Second, start.Add(c.after))
		if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || (n == 0) != c.kept {
			t.Errorf("%d outcomes were removed after %v, %v", n, c.after, err)
		}
		found, err := g.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Payload: []byte("k")}.Build())
		if err != nil || found.HasOutcome() != c.kept {
			t.Errorf("after %v the outcome is there = %v, %v; want %v", c.after, found.HasOutcome(), err, c.kept)
		}
	}
}

// TestAPreparedRequestKeepsAnOutcomeThatWasNotPrepared has a process remove
// expired outcomes after a prepared request found one that was recorded without
// it. The outcome has one entry in the index of expiries, with the later time.
func TestAPreparedRequestKeepsAnOutcomeThatWasNotPrepared(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	const window = 2 * time.Hour
	for _, by := range []string{"commit", "packet", "lookup", "atomic-lookup"} {
		t.Run(by, func(t *testing.T) {
			domain := "kept-for-prepared-" + by
			g, err := openGatewayWithOptions("/tmp/4500.cluster", domain, domain, 1, WithOutcomeRetention(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now().Truncate(time.Second)
			now := start
			g.setClock(func() time.Time { return now })
			first, err := g.CommitDecision(ctx, decision("a", "k", 0, 1))
			if err != nil {
				t.Fatal(err)
			}
			request := decision("a", "k", 1, 1)
			request.SetPrepared(true)
			request.SetDecideBefore(timestamppb.New(start.Add(window)))
			lookup := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Payload: []byte("k"),
				Prepared: true, DecideBefore: request.GetDecideBefore()}.Build()
			find := func() (token string, err error) {
				switch by {
				case "packet":
					outs, errs := g.commitPacket(ctx, []*v.CommitDecisionRequest{request, decision("b", now.String(), 0, 0)})
					return outs[0].GetToken(), errs[0]
				case "lookup":
					out, err := g.LookupDecision(ctx, lookup)
					return out.GetOutcome().GetToken(), err
				case "atomic-lookup":
					out, err := g.LookupAtomic(ctx, v.LookupAtomicRequest_builder{First: lookup}.Build())
					return out.GetOutcome().GetToken(), err
				}
				out, err := g.CommitDecision(ctx, request)
				return out.GetToken(), err
			}
			for _, after := range []time.Duration{time.Minute, time.Hour + 2*cellatomic.ClockSkew, window - time.Second} {
				now = start.Add(after)
				if _, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil {
					t.Fatal(err)
				}
				if token, err := find(); err != nil || token != first.GetToken() {
					t.Fatalf("%v later the request has the token %q, %v; want the first one", after, token, err)
				}
			}
			entries, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
				key := g.outcomeExpiryKey(0, start.Add(window).Unix(), store.StreamRef{Type: "cart", ID: "a"}, "k")
				old := g.outcomeExpiryKey(0, start.Add(time.Hour).Unix(), store.StreamRef{Type: "cart", ID: "a"}, "k")
				return [2]bool{tx.Get(old).MustGet() != nil, tx.Get(key).MustGet() != nil}, nil
			})
			if err != nil || entries != [2]bool{false, true} {
				t.Errorf("the index has the former and the later time = %v, %v", entries, err)
			}
			now = start.Add(window + 2*cellatomic.ClockSkew)
			if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n == 0 {
				t.Errorf("%d outcomes were removed in the end, %v", n, err)
			}
		})
	}
}

func TestGroupCommitIsolatesStreamCorruption(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openGateway("/tmp/4500.cluster", "group-isolate", "group-isolate", 2)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt one stream's head so splitHead returns gap() (DataLoss).
	badRef := store.StreamRef{Type: "cart", ID: "corrupt-stream"}
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(g.streamKey("head", badRef), []byte("bad"))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	outs, errs := g.commitPacket(ctx, []*v.CommitDecisionRequest{
		decision("corrupt-stream", "k-bad", 0, 1),
		decision("healthy-stream", "k-good", 0, 1),
	})
	if connect.CodeOf(errs[0]) != connect.CodeDataLoss {
		t.Fatalf("corrupt member err = %v, want DataLoss", errs[0])
	}
	if errs[1] != nil || outs[1].GetVersion() != 1 {
		t.Fatalf("healthy sibling failed in group packet: out=%v err=%v", outs[1], errs[1])
	}
}

func TestExpiredGrantsOnFoundationDB(t *testing.T) {
	fdbtest.RequireClusters(t)
	clk := newTestClock(time.Now().Truncate(time.Second))
	g, err := openGatewayWithOptions("/tmp/4501.cluster", "grant-lease", "grant-lease", 1)
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	celltest.CheckExpiredGrants(t, g.client(), clk.Add)
}

func TestOverdueForALaterReleaseOnFoundationDB(t *testing.T) {
	fdbtest.RequireClusters(t)
	clk := newTestClock(time.Now().Truncate(time.Second))
	g, err := openGatewayWithOptions("/tmp/4501.cluster", "grant-overdue", "grant-overdue", 1)
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	celltest.CheckOverdueForLater(t, g.client(), clk.Add)
}

func TestAParkedStreamDoesNotReadTheOthersOnFoundationDB(t *testing.T) {
	fdbtest.RequireClusters(t)
	domain := rand.Text()
	g, err := openGateway("/tmp/4501.cluster", domain, domain, 1)
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckParkedApart(t, g.client(), func(key string) {
		t.Helper()
		if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
			entries, err := g.readState(tx, 0, []string{key})
			if err != nil || entries[0].GetVersion() == 0 {
				return nil, fmt.Errorf("no entry: %v", err)
			}
			return nil, g.writeState(tx, 0, key, entries[0], v.StateEntry_builder{Key: key, Version: entries[0].GetVersion(), Value: []byte("{")}.Build())
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRenewGrantMaxAgeCap(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Second)
	clk := newTestClock(base)
	g, err := openGatewayWithOptions("/tmp/4501.cluster", "grant-cap", "grant-cap", 2, WithMaxGrantAge(25*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	c := g.client()
	if _, err := c.CommitDecision(ctx, decision("s1", "k1", 0, 1)); err != nil {
		t.Fatal(err)
	}
	pulled, err := pullGrant(ctx, c, "capped")
	if err != nil || pulled.GetGrantId() == "" {
		t.Fatalf("Pull = %v, %v", pulled, err)
	}
	// Renew cleanly at t=8s, t=16s, t=22s.
	for _, off := range []time.Duration{8 * time.Second, 16 * time.Second, 22 * time.Second} {
		clk.Set(base.Add(off))
		if _, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "capped", GrantId: pulled.GetGrantId()}.Build()); err != nil {
			t.Fatalf("RenewGrant at %v = %v, want nil", off, err)
		}
	}
	// At t=25s (before lease expires at 32s, but at maxGrantAge=25s), RenewGrant must abort.
	clk.Set(base.Add(25 * time.Second))
	if _, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: "capped", GrantId: pulled.GetGrantId()}.Build()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("RenewGrant at maxGrantAge = %v, want Aborted", err)
	}
}

// TestAuditStatus has the four things an operator has to tell apart.
func TestAuditStatus(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openCart("/tmp/4500.cluster", "audit-status", "audit-status")
	if err != nil {
		t.Fatal(err)
	}
	clock := newTestClock(time.Now())
	g.setClock(clock.Now)
	want := func(state v.AuditStatus_State, succeeded time.Time) {
		t.Helper()
		out, err := g.ReadAudit(ctx, &v.ReadAuditRequest{})
		if err != nil {
			t.Fatal(err)
		}
		a := out.GetAudit()
		if a.GetState() != state || a.HasSucceededAt() == succeeded.IsZero() || a.HasExpiresAt() == succeeded.IsZero() {
			t.Fatalf("audit = %v, want %v", a, state)
		}
		if !succeeded.IsZero() && (!a.GetSucceededAt().AsTime().Equal(succeeded) || !a.GetExpiresAt().AsTime().Equal(succeeded.Add(auditLifetime))) {
			t.Fatalf("audit = %v, want one of %v", a, succeeded)
		}
	}
	want(v.AuditStatus_STATE_PENDING, time.Time{})
	at := clock.Now()
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	clock.Add(auditLifetime - 1)
	want(v.AuditStatus_STATE_FRESH, at)
	clock.Add(1)
	want(v.AuditStatus_STATE_STALE, at)
	if err := g.halt(); err != nil {
		t.Fatal(err)
	}
	want(v.AuditStatus_STATE_DAMAGED, time.Time{})
	if _, err := g.ReadOperations(ctx, &v.ReadOperationsRequest{}); err != nil {
		t.Fatal("the operations of a halted Cell:", err)
	}
}

func TestOperatorReadsDuringAuditHalt(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openCart("/tmp/4500.cluster", "audit-inspection", "audit-inspection")
	if err != nil {
		t.Fatal(err)
	}
	out, err := g.CommitDecision(ctx, decision("one", "one", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.halt(); err != nil {
		t.Fatal(err)
	}
	if _, err = g.CaptureReplay(ctx, &v.CaptureReplayRequest{}); !errors.Is(err, errAuditHalted) {
		t.Fatal(err)
	}
	latest, err := g.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 1}.Build())
	if err != nil || len(latest.GetCuts()) != 1 {
		t.Fatal(latest, err)
	}
	cut := latest.GetCuts()[0]
	req := v.ReadReplayRequest_builder{Source: g.source, Shard: cut.GetShard(), EndPosition: cut.GetEndPosition()}.Build()
	if _, err = g.ReadReplay(ctx, req); !errors.Is(err, errAuditHalted) {
		t.Fatal(err)
	}
	page, err := g.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: req}.Build())
	if err != nil || len(page.GetPage().GetRecords()) != 1 {
		t.Fatal(page, err)
	}
	if _, err = g.ReadEvent(ctx, v.ReadEventRequest_builder{Position: tokens.End(t, out.GetToken())}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err = g.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: "cart"}.Build()); err != nil {
		t.Fatal(err)
	}
	// The lifetime total does not depend on the log ranges being readable.
	_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		for j := range g.shards {
			rng, e := fdb.PrefixRange(g.key(j, "log"))
			if e != nil {
				return nil, e
			}
			tx.ClearRange(rng)
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	a, err := g.ReadActivity(ctx, v.ReadActivityRequest_builder{BucketNanos: int64(time.Minute)}.Build())
	if err != nil || a.GetTotalEvents() != 1 {
		t.Fatal(a, err)
	}
}

// Sends that wait for an owner which never comes, more than one purge looks at, hold
// up neither the ones whose owner is there nor the other outcomes.
func TestWaitingSendsHoldUpNothing(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	base := time.Now().Truncate(time.Second)
	clk := newTestClock(base)
	name := rand.Text()
	g, err := openGatewayWithOptions("/tmp/4501.cluster", name, name, 2, WithOutcomeRetention(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	g.setClock(clk.Now)
	const limit = 3
	ids := map[string]int{"stuck": 2 * limit, "early": 2 * limit, "nobody": 2 * limit, "free": 1}
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		for id, n := range ids {
			for i := range n {
				r := sentDecision(g, "a", fmt.Sprint(id, i), 0, 0)
				r.GetEffect().SetProcessingId(id)
				if _, err := g.restoreSend(tx, v.CommitDecisionRequest_builder{Command: "pay", CommandId: r.GetCommandId(), Effect: r.GetEffect()}.Build(), true, []string{"known"}); err != nil {
					return nil, err
				}
			}
		}
		for id, owner := range map[string]string{"stuck": "known", "free": "new", "early": "registered without lanes"} {
			g.own(tx, id, owner)
		}
		g.recordStart(tx, "known", subscriber{}, "")
		g.recordStart(tx, "new", subscriber{}, "")
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{sentDecision(g, "b", "other", 0, 0)}}.Build()); err != nil {
		t.Fatal(err)
	}
	clk.Add(10*time.Minute + cellatomic.ClockSkew + time.Second)
	if n, err := g.PurgeExpiredOutcomes(ctx, limit); err != nil || n != 1 {
		t.Fatalf("the purge looked at %d outcomes, %v, want only the other one", n, err)
	}
	waits := map[string]int{}
	seen := 0
	groups, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		for j := range g.shards {
			for id := range ids {
				waits[id] += len(tx.GetRange(tupleChildren(g.waitingKey(j, id, g.log.Epoch())), fdb.RangeOptions{}).GetSliceOrPanic())
			}
			for _, kv := range tx.GetRange(tupleChildren(g.key(j, "outcome_exp")), fdb.RangeOptions{}).GetSliceOrPanic() {
				if bytes.Equal(kv.Value, eventDone) {
					seen++
				}
			}
		}
		return len(tx.GetRange(tupleChildren(g.key(0, "wait")), fdb.RangeOptions{}).GetSliceOrPanic()), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ids["free"] = 0
	if !maps.Equal(waits, ids) || seen != 1 || groups != 3 {
		t.Errorf("waiting: %v, looked at %d others, %v groups", waits, seen, groups)
	}
}

// The outcome of an effect that was recorded with a retention goes also when the
// process that looks at it has none. One that a restore put back then stays.
func TestAProcessWithoutARetentionKeepsWhatWasRestored(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	name := rand.Text()
	recorder, err := openGatewayWithOptions("/tmp/4501.cluster", name, name, 1, WithOutcomeRetention(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{sentDecision(recorder, "a", "recorded", 0, 0)}}.Build()); err != nil {
		t.Fatal(err)
	}
	g, err := openGateway("/tmp/4501.cluster", name, name, 1)
	if err != nil {
		t.Fatal(err)
	}
	clk := newTestClock(time.Now())
	g.setClock(clk.Now)
	r := sentDecision(g, "a", "restored", 0, 0)
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		return g.restoreSend(tx, v.CommitDecisionRequest_builder{Command: "pay", CommandId: r.GetCommandId(), Effect: r.GetEffect()}.Build(), false, nil)
	}); err != nil {
		t.Fatal(err)
	}
	for _, looked := range []int{2, 1, 0} {
		clk.Add(cellatomic.EffectRecheck + cellatomic.ClockSkew + time.Second)
		if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != looked {
			t.Fatalf("the purge looked at %d outcomes, %v, want %d", n, err, looked)
		}
	}
	left, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		var ids []string
		for _, kv := range tx.GetRange(tupleChildren(g.key(0, "outcome")), fdb.RangeOptions{}).GetSliceOrPanic() {
			key, err := tuple.Unpack(kv.Key)
			if err != nil {
				return nil, err
			}
			ids = append(ids, key[len(key)-1].(string))
		}
		return ids, nil
	})
	if err != nil || !slices.Equal(left.([]string), []string{r.GetCommandId()}) {
		t.Errorf("left %v, %v, want the restored one", left, err)
	}
}
