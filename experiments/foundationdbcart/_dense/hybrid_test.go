package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestHybrid(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	g, _ := pair(t, 1)
	ctx := t.Context()
	var version uint64
	var first string
	for i := 0; i < 68; i++ {
		n := 1
		if i == 32 {
			n = 256
		}
		if i == 0 || i == 33 {
			n = 0
		}
		req := decision("x", fmt.Sprint(i), version, n)
		out, err := g.CommitDecision(ctx, req)
		if err != nil {
			t.Fatal(i, err)
		}
		version += uint64(n)
		again, err := g.CommitDecision(ctx, req)
		if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() || out.GetVersion() != version {
			t.Fatal(i, again, err)
		}
		if i == 1 {
			first = out.GetToken()
		}
	}
	if _, err := g.CommitDecision(ctx, decision("x", "stale", 1, 1)); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	check := func(through uint64) []*v.ClusterRecord {
		var rows []*v.ClusterRecord
		for uint64(len(rows)) < through {
			p, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "x", AfterVersion: uint64(len(rows)), ThroughVersion: through}.Build())
			if err != nil || len(p.GetRecords()) == 0 || p.GetThroughVersion() != through {
				t.Fatal(len(rows), err)
			}
			for _, r := range p.GetRecords() {
				if r.GetVersion() != uint64(len(rows))+1 || r.GetStreamId() != "x" || r.GetPosition() == "" {
					t.Fatal(r)
				}
				rows = append(rows, r)
			}
		}
		return rows
	}
	all := check(version)
	if all[0].GetPosition() != first {
		t.Fatal(first)
	}
	for _, n := range []uint64{1, 32, 33, 285, 288, 320} {
		rows := check(n)
		for i, r := range rows {
			if !proto.Equal(r, all[i]) {
				t.Fatal(i)
			}
		}
	}
	_, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		for kind, want := range map[string]int{"history": 0, "directory": 2, "log": int(version)} {
			bounds, e := fdb.PrefixRange(g.familyKey(kind))
			if e != nil {
				return nil, e
			}
			if got := len(tx.GetRange(bounds, fdb.RangeOptions{}).GetSliceOrPanic()); got != want {
				return nil, fmt.Errorf("%s rows %d want %d", kind, got, want)
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestHybridDamagedDirectory(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	g, _ := pair(t, 1)
	ctx := t.Context()
	var token string
	for i := range 33 {
		out, err := g.CommitDecision(ctx, decision("x", fmt.Sprint(i), uint64(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			token = out.GetToken()
		}
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Clear(g.key("directory", "x", 32))
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "x"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	if _, err := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "sub", Token: token}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	if err := g.auditLog(); err == nil {
		t.Fatal("missing directory passed audit")
	}
	if _, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: "sub"}.Build()); err == nil {
		t.Fatal("missing audit fence")
	}
}

type observedRead struct {
	fdb.Transactor
	started chan struct{}
}

func (r *observedRead) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	close(r.started)
	return r.Transactor.ReadTransact(fn)
}

func TestHybridOverlap(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	g, _ := pair(t, 1)
	ctx := t.Context()
	if _, err := g.CommitDecision(ctx, decision("x", "k", 0, 1)); err != nil {
		t.Fatal(err)
	}
	watch := &observedRead{g.db, make(chan struct{})}
	g.db = watch
	g.replica = func(ctx context.Context, _ string, _ uint64, _ int) map[uint64]*v.ClusterRecord {
		select {
		case <-watch.started:
		case <-time.After(time.Second):
			t.Error("FDB blocked on read replica")
		}
		return nil
	}
	p, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "x"}.Build())
	if err != nil || p.GetThroughVersion() != 1 {
		t.Fatal(p, err)
	}
}

func TestHybridSmallHead(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_SMALL_HEAD", "1")
	g, peer := pair(t, 1)
	ctx := t.Context()
	var tokens []string
	for i := range 42 {
		out, err := g.CommitDecision(ctx, decision("x", fmt.Sprint(i), uint64(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, out.GetToken())
	}
	_, err := peer.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		raw := tx.Get(peer.key("head", "x")).MustGet()
		if len(raw) != 2*entryBytes {
			return nil, fmt.Errorf("head bytes %d want %d", len(raw), 2*entryBytes)
		}
		stamps, err := peer.positions(tx, "x", 7, 34, raw)
		if err != nil {
			return nil, err
		}
		for i, s := range stamps {
			if peer.token(0, s.Bytes()) != tokens[i+7] {
				return nil, fmt.Errorf("wrong stamp at version %d", i+8)
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FDB_SMALL_HEAD", "0")
	if _, err := open(t.Name(), "cart", "source-"+t.Name(), 1); err == nil {
		t.Fatal("reopened with different directory size")
	}
}
