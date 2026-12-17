//go:build densesystem

package main

import (
	"connectrpc.com/connect/v2"
	"testing"
	"time"
)

func TestHybridCachedHead(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_SMALL_HEAD", "FDB_SHORT_KEYS", "FDB_DECISION_INDEX"} {
		t.Setenv(name, "1")
	}
	g, peer := pair(t, 4)
	ctx := t.Context()
	now := time.Now()
	g.now = func() time.Time { return now }
	g.hint = &readHint{heads: new(headCache)}
	pairWrite := func(key string, version uint64, c *writeClock) groupResults {
		return g.commitStampedGroup([]*job{{ctx: ctx, r: decision("a", key, version, 1)}, {ctx: ctx, r: decision("b", key, version, 1)}}, c)
	}
	for i, key := range []string{"first", "second", "third"} {
		got := pairWrite(key, uint64(i), nil)
		if got[0].err != nil || got[1].err != nil || g.hint.heads.hits.Load() != uint64(2*i) {
			t.Fatal(i, got, g.hint.heads.hits.Load())
		}
	}
	reject := decision("a", "peer", 3, 0)
	reject.SetRejection([]byte("no"))
	if _, err := peer.CommitDecision(ctx, reject); err != nil {
		t.Fatal(err)
	}
	var c writeClock
	got := pairWrite("peer", 3, &c)
	if g.hint.heads.hits.Load() != 6 || c.attempts < 2 || !got[0].out.GetReplayed() || string(got[0].out.GetRejection()) != "no" || got[1].out.GetVersion() != 4 {
		t.Fatal(c, got)
	}
	now = now.Add(time.Second)
	got = pairWrite("new", 4, nil)
	if g.hint.heads.hits.Load() != 6 || connect.CodeOf(got[0].err) != connect.CodeAborted || got[1].out.GetVersion() != 5 {
		t.Fatal(got)
	}
	if err := peer.auditLog(); err != nil {
		t.Fatal(err)
	}
}
