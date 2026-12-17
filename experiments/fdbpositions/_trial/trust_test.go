//go:build fdbnative

package main

import (
	"errors"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"slices"
	"testing"
	"time"
)

func TestTrust(t *testing.T) {
	db := openTrial(t)
	fresh := func(n int) *receiver {
		r := newReceiver(db, true, true)
		for _, c := range schedule("shard", n) {
			r.write(t, c)
		}
		if err := r.audit(); err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := fresh(65)
	a, err := r.pull()
	if err != nil || len(a.rows) != 32 {
		t.Fatal(err)
	}
	if _, err := r.pull(); !errors.Is(err, busy) {
		t.Fatal("overlapping grant", err)
	}
	bad := a
	bad.after.seen--
	if err := r.ack(bad); err == nil {
		t.Fatal("edited grant")
	}
	r.offset += 11 * time.Second
	if err := r.ack(a); err == nil {
		t.Fatal("expired grant")
	}
	b, err := r.pull()
	if err != nil || b.after != a.after || b.id == a.id {
		t.Fatal("redelivery", err)
	}
	if err := r.ack(a); err == nil {
		t.Fatal("replaced grant")
	}
	if err := r.ack(b); err != nil {
		t.Fatal(err)
	}
	if err := r.ack(b); err == nil {
		t.Fatal("repeated grant")
	}
	if ok, err := r.passed(r.expected[31].rows[0]); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := r.audit(); err != nil {
		t.Fatal(err)
	}
	r.offset += 2 * time.Minute
	if _, err := r.pull(); !errors.Is(err, blocked) {
		t.Fatal("audit outage", err)
	}

	r = fresh(65)
	missing := r.expected[15].rows[0]
	r.change(t, missing.key(), nil)
	a, err = r.pull()
	if err != nil || a.after.pos != r.expected[32].rows[0].pos {
		t.Fatal("expected a shifted page", err)
	}
	if err := r.ack(a); err != nil {
		t.Fatal(err)
	}
	if ok, err := r.passed(r.expected[32].rows[0]); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := r.passed(missing); !errors.Is(err, gap) {
		t.Fatal("missing target", err)
	}
	b, err = r.pull()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.audit(); err == nil {
		t.Fatal("audit missed deletion")
	}
	if err := r.ack(b); !errors.Is(err, blocked) {
		t.Fatal("audit failed to fence", err)
	}
	if _, err := r.pull(); !errors.Is(err, blocked) {
		t.Fatal("pull after fence", err)
	}
	if _, err := r.passed(r.expected[32].rows[0]); !errors.Is(err, blocked) {
		t.Fatal("wait after fence", err)
	}
	t.Log("deleted event 16 of 65: ACK reached event 33, Passed(33) succeeded, Passed(16) failed, audit fenced Pull, ACK and Passed")
	r = fresh(3)
	r.change(t, r.expected[1].rows[0].key(), nil)
	if _, err := r.pull(); !errors.Is(err, gap) {
		t.Fatal("short final page", err)
	}
	r = fresh(3)
	r.change(t, r.expected[1].rows[0].key(), []byte("bad"))
	if _, err := r.pull(); !errors.Is(err, gap) {
		t.Fatal("malformed event", err)
	}
	r = fresh(3)
	a, err = r.pull()
	if err != nil {
		t.Fatal(err)
	}
	r.change(t, r.expected[0].rows[0].key(), nil)
	if err := r.ack(a); err != nil {
		t.Fatal("trusted ACK reread the log", err)
	}
	if err := r.audit(); err == nil {
		t.Fatal("missed deletion after grant")
	}
	r = fresh(3)
	history := r.source + "e" + r.expected[1].c.envelope(0, 1)[:16]
	r.change(t, history, nil)
	a, err = r.pull()
	if err != nil {
		t.Fatal("trusted pull joined history", err)
	}
	if err := r.ack(a); err != nil {
		t.Fatal(err)
	}
	if _, err := r.passed(r.expected[1].rows[0]); !errors.Is(err, gap) {
		t.Fatal("missing history", err)
	}
	if err := r.audit(); err == nil {
		t.Fatal("missed deleted history")
	}
	t.Log("short tail and malformed rows stopped Pull; deletion after grant and missing history reached ACK and failed audit")
	r = fresh(3)
	a, err = r.pull()
	if err != nil {
		t.Fatal(err)
	}
	c := schedule("shard", 4)[3]
	c.streams = slices.Repeat(c.streams, 4)
	r.write(t, c)
	if err := r.ack(a); err != nil {
		t.Fatal(err)
	}
	b, err = r.pull()
	if err != nil || b.lag != 4 || len(b.rows) != 4 {
		t.Fatal("siblings", err)
	}
	if err := r.ack(b); err != nil {
		t.Fatal(err)
	}
	if err := r.audit(); err != nil {
		t.Fatal(err)
	}
	measureTrust(t, db)
}

func measureTrust(t *testing.T, db fdb.Database) {
	arms := []*receiver{newReceiver(db, false, false), newReceiver(db, true, false), newReceiver(db, true, true)}
	names := []string{"dense", "sparse-full", "sparse-trusted"}
	cs := schedule("shard", 4096)
	prev := 0
	for _, depth := range []int{64, 4096} {
		for _, c := range cs[prev:depth] {
			for _, r := range arms {
				r.write(t, c)
			}
		}
		prev = depth
		var samples [3][]time.Duration
		for i := range 102 {
			for j := range arms {
				k := (i + j) % len(arms)
				r := arms[k]
				start := time.Now()
				v, err := db.Transact(func(tx fdb.Transaction) (any, error) { return r.window(tx, nil, r.trusted) })
				elapsed := time.Since(start)
				if err != nil {
					t.Fatal(err)
				}
				got := v.(page)
				if got.lag != uint64(depth) || got.scanned != [3]int{32, depth, 32}[k] || len(got.rows) != pageSize {
					t.Fatal("page", k, got.scanned, got.lag)
				}
				if i >= 2 {
					samples[k] = append(samples[k], elapsed)
				}
			}
		}
		for k, ds := range samples {
			slices.Sort(ds)
			t.Logf("read depth=%d %s median=%v p95=%v", depth, names[k], ds[49], ds[94])
		}
	}
	for _, r := range arms {
		if err := r.audit(); err != nil {
			t.Fatal(err)
		}
	}
	var pulls, acks [3][]time.Duration
	var elapsed [3]time.Duration
	for i := range len(cs) / pageSize {
		for j := range arms {
			k := (i + j) % len(arms)
			r := arms[k]
			start := time.Now()
			g, err := r.pull()
			pull := time.Since(start)
			if err != nil || len(g.rows) != pageSize || g.lag != uint64(len(cs)-i*pageSize) {
				t.Fatal("pull", i, k, err)
			}
			for offset, row := range g.rows {
				want := r.expected[i*pageSize+offset]
				if string(row.Key) != want.rows[0].key() || string(row.Value) != want.c.envelope(0, 1) {
					t.Fatal("delivery mismatch", i, k, offset)
				}
			}
			start = time.Now()
			if err := r.ack(g); err != nil {
				t.Fatal("ACK", i, k, err)
			}
			ack := time.Since(start)
			elapsed[k] += pull + ack
			pulls[k] = append(pulls[k], pull)
			acks[k] = append(acks[k], ack)
		}
	}
	for k, r := range arms {
		if last, err := r.pull(); err != nil || len(last.rows) != 0 {
			t.Fatal("not drained", err)
		}
		if ok, err := r.passed(r.expected[len(cs)-1].rows[0]); !ok || err != nil {
			t.Fatal("missing last", err)
		}
		start := time.Now()
		if err := r.audit(); err != nil {
			t.Fatal(err)
		}
		audit := time.Since(start)
		slices.Sort(pulls[k])
		slices.Sort(acks[k])
		t.Logf("drain %s events/s=%.1f Pull p95=%v ACK p95=%v audit=%v", names[k], float64(len(cs))/elapsed[k].Seconds(), pulls[k][121], acks[k][121], audit)
	}
}
