package main

import (
	"bytes"
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestStampedRangeAudit(t *testing.T) { testShardModes(t, checkRangeAudit) }

func checkRangeAudit(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	for _, id := range []string{"z", "a", "m"} {
		if _, e := a.CommitDecision(ctx, decision(id, "first", 0, 120)); e != nil {
			t.Fatal(e)
		}
	}
	calls := 0
	a.auditPause = func() {
		calls++
		if calls == 1 {
			if _, e := b.CommitDecision(ctx, decision("b", "later", 0, 3)); e != nil {
				t.Fatal(e)
			}
		}
	}
	if e := a.auditLog(); e != nil || calls != 2 {
		t.Fatal(calls, e)
	}
	if e := b.auditLog(); e != nil {
		t.Fatal(e)
	}
	if h, e := b.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "b"}.Build()); e != nil || len(h.GetRecords()) != 3 {
		t.Fatal(h, e)
	}
	if _, e := a.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(a.key("history", "m", 100)); return nil, nil }); e != nil {
		t.Fatal(e)
	}
	if e := a.auditLog(); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("missing history", e)
	}
	if _, e := b.Pull(ctx, v.PullRequest_builder{Subscriber: "s"}.Build()); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("missing fence", e)
	}
}

func TestStampedRangeFallback(t *testing.T) { testShardModes(t, checkRangeFallback) }

func checkRangeFallback(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	a, _ := pair(t, 1)
	for i := range 12 {
		req := decision("id", string(rune('a'+i)), uint64(16*i), 16)
		for _, event := range req.GetEvents() {
			event.SetData(make([]byte, 48<<10))
		}
		if _, e := a.CommitDecision(t.Context(), req); e != nil {
			t.Fatal(e)
		}
	}
	if e := a.auditLog(); e != nil {
		t.Fatal(e)
	}
	if _, e := a.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(a.key("history", "id", 1), []byte("bad"))
		return nil, nil
	}); e != nil {
		t.Fatal(e)
	}
	if e := a.auditLog(); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("corrupted fallback", e)
	}
}

func TestStampedRangeDamage(t *testing.T) { testShardModes(t, checkRangeDamage) }

func checkRangeDamage(t *testing.T) {
	for _, kind := range []string{"log", "history"} {
		t.Run(kind, func(t *testing.T) {
			t.Setenv("FDB_STAMPED", "1")
			t.Setenv("FDB_RANGE_AUDIT", "1")
			a, b := pair(t, 1)
			ctx := t.Context()
			out, e := a.CommitDecision(ctx, decision("one", "cmd", 0, 1))
			if e != nil {
				t.Fatal(e)
			}
			if e := a.auditLog(); e != nil {
				t.Fatal(e)
			}
			stamp, e := a.stamp(0, out.GetToken())
			if e != nil {
				t.Fatal(e)
			}
			_, e = a.db.Transact(func(tx fdb.Transaction) (any, error) {
				if kind == "log" {
					tx.Clear(a.key("log", 0, stamp))
				} else {
					key := a.key("history", "one", 1)
					raw := tx.Get(key).MustGet()
					raw[len(raw)-1] ^= 1
					tx.Set(key, raw)
				}
				return nil, nil
			})
			if e != nil {
				t.Fatal(e)
			}
			if e := b.auditLog(); connect.CodeOf(e) != connect.CodeDataLoss {
				t.Fatal(e)
			}
			if _, e := a.Passed(ctx, v.PassedRequest_builder{Subscriber: "s", Token: out.GetToken()}.Build()); connect.CodeOf(e) != connect.CodeDataLoss {
				t.Fatal(e)
			}
		})
	}
}

func TestStampedExactAudit(t *testing.T) { testShardModes(t, checkExactAudit) }

func checkExactAudit(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_EXACT_AUDIT", "1")
	a, b := pair(t, 1)
	for i := range 2 {
		if _, e := a.CommitDecision(t.Context(), decision("one", string(rune('a'+i)), uint64(256*i), 256)); e != nil {
			t.Fatal(e)
		}
	}
	pages := 0
	a.auditPause = func() { pages++ }
	if e := a.auditLog(); e != nil || pages != 2 {
		t.Fatal(pages, e)
	}
	if _, e := b.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(b.key("history", "one", 257)); return nil, nil }); e != nil {
		t.Fatal(e)
	}
	if e := a.auditLog(); connect.CodeOf(e) != connect.CodeDataLoss {
		t.Fatal("missed second page damage", e)
	}
}

func testShardModes(t *testing.T, check func(*testing.T)) {
	t.Helper()
	for _, mode := range []string{"0", "1"} {
		t.Run("shard-read-"+mode, func(t *testing.T) {
			t.Setenv("FDB_SHARD_READ", mode)
			check(t)
		})
	}
}

// Count point checks separately from the per-shard counter read.
type auditProbe struct {
	fdb.Transactor
	history fdb.Key
	points  int
}

type auditProbeRead struct {
	fdb.ReadTransaction
	probe *auditProbe
}

func (p *auditProbe) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	return p.Transactor.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return fn(auditProbeRead{tx, p})
	})
}

func (r auditProbeRead) Get(k fdb.KeyConvertible) fdb.FutureByteSlice {
	if bytes.HasPrefix(k.FDBKey(), r.probe.history) {
		r.probe.points++
	}
	return r.ReadTransaction.Get(k)
}

func TestStampedRangeTail(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_SHARD_READ", "1")
	g, b := pair(t, 1)
	for i := range 256 {
		if _, err := g.CommitDecision(t.Context(), decision("z", fmt.Sprint(i), uint64(i*256), 256)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := g.CommitDecision(t.Context(), decision("a", "tail", 0, 1)); err != nil {
		t.Fatal(err)
	}
	p := &auditProbe{Transactor: g.db, history: g.familyKey("history", 0)}
	g.db = p
	g.auditPause = func() {
		g.auditPause = nil
		if _, err := b.CommitDecision(t.Context(), decision("b", "later", 0, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.auditLog(); err != nil || p.points != 1 {
		t.Fatal("history point checks", p.points, err)
	}
	if _, err := b.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(b.key("history", "a", 1)); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if err := g.auditLog(); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("missing tail", err)
	}
	if _, err := b.Pull(t.Context(), v.PullRequest_builder{Subscriber: "s"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("missing fence", err)
	}
}
