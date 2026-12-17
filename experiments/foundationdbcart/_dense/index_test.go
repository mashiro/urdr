package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestStampedIndex(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_INDEX", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	r := decision("cart", "one", 0, 33)
	out, err := a.CommitDecision(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.auditLog(); err != nil {
		t.Fatal(err)
	}
	s, err := b.stamp(0, out.GetToken())
	if err != nil {
		t.Fatal(err)
	}
	key := b.key("log", 0, s)
	_, err = b.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		h := tx.Get(b.key("history", "cart", 33)).MustGet()
		digest := sha256.Sum256(tx.Get(key).MustGet())
		if !bytes.Equal(h, append(s.Bytes(), digest[:]...)) {
			t.Errorf("expected stamp plus digest, got %d bytes", len(h))
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	h := v.ReadHistoryRequest_builder{StreamId: "cart", AfterVersion: 32}.Build()
	page, err := b.ReadHistory(ctx, h)
	if err != nil || len(page.GetRecords()) != 1 || page.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(page, err)
	}
	_, err = b.db.Transact(func(tx fdb.Transaction) (any, error) {
		rec := new(v.ClusterRecord)
		if err := proto.Unmarshal(tx.Get(key).MustGet(), rec); err != nil {
			return nil, err
		}
		rec.GetEvent().SetData([]byte("altered"))
		data, err := proto.Marshal(rec)
		tx.Set(key, data)
		return nil, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.ReadHistory(ctx, h); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Errorf("altered log returned through history: %v", err)
	}
	if _, err = a.Passed(ctx, v.PassedRequest_builder{Subscriber: "sub", Token: out.GetToken()}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	if err = a.auditLog(); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	if _, err = b.Pull(ctx, v.PullRequest_builder{Subscriber: "sub"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	t.Setenv("FDB_INDEX", "0")
	if _, err := open(a.domain, a.typ, a.source, 1); err == nil {
		t.Error("index opened as full history")
	}
}

// TestIndexReads measures completed Gateway reads against a disposable FDB.
func TestIndexReads(t *testing.T) {
	if os.Getenv("FDB_READ_TRIAL") != "1" {
		t.Skip("set FDB_READ_TRIAL=1")
	}
	t.Setenv("FDB_STAMPED", "1")
	ctx := t.Context()
	for _, name := range []string{"copyA", "idxA", "idxB", "copyB"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("FDB_INDEX", "0")
			if strings.HasPrefix(name, "idx") {
				t.Setenv("FDB_INDEX", "1")
			}
			a, b := pair(t, 64)
			ids := make([]string, 128)
			for i := range ids {
				id := fmt.Sprintf("cart%08d", i)
				ids[i] = id
				req := decision(id, "create", 0, pageSize)
				for _, event := range req.GetEvents() {
					event.SetData(bytes.Repeat([]byte{byte(i)}, 96))
				}
				if _, err := a.CommitDecision(ctx, req); err != nil {
					t.Fatal(err)
				}
			}
			if err := b.auditLog(); err != nil {
				t.Fatal(err)
			}
			for _, n := range []int{1, pageSize} {
				var timings []int64
				for i := range 1152 {
					id := ids[i%len(ids)]
					req := v.ReadHistoryRequest_builder{StreamId: id, ThroughVersion: uint64(n)}.Build()
					start := time.Now()
					page, err := b.ReadHistory(ctx, req)
					elapsed := time.Since(start).Nanoseconds()
					if err != nil || len(page.GetRecords()) != n {
						t.Fatal(err, page)
					}
					for j, r := range page.GetRecords() {
						if r.GetVersion() != uint64(j+1) || r.GetStreamId() != id || r.GetEvent().GetData()[0] != byte(i%len(ids)) || r.GetPosition() == "" {
							t.Fatal(r)
						}
					}
					if i >= len(ids) {
						timings = append(timings, elapsed)
					}
				}
				slices.Sort(timings)
				fmt.Println("HISTORY", name, n, len(timings), timings[511], timings[972], timings[1013])
			}
		})
	}
}

func TestStampedIndexedCommand(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_INDEX", "1")
	checkCombinedRead(t)
}

func TestStampedIndexTargets(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_INDEX", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	r := decision("one", "create", 0, 1)
	out, err := a.CommitDecision(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.CommitDecision(ctx, decision("other", "create", 0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	h := v.ReadHistoryRequest_builder{StreamId: "one"}.Build()
	key := a.key("history", "one", 1)
	stamp, err := b.stamp(0, out.GetToken())
	if err != nil {
		t.Fatal(err)
	}
	logKey := a.key("log", 0, stamp)
	for _, bad := range []string{"truncated", "redirected", "missing"} {
		_, err := a.db.Transact(func(tx fdb.Transaction) (any, error) {
			switch bad {
			case "truncated":
				tx.Set(key, stamp.Bytes())
			case "redirected":
				tx.Set(key, tx.Get(a.key("history", "other", 1)).MustGet())
			case "missing":
				digest := sha256.Sum256(tx.Get(logKey).MustGet())
				tx.Set(key, append(stamp.Bytes(), digest[:]...))
				tx.Clear(logKey)
			}
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.ReadHistory(ctx, h); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(bad, err)
		}
		if _, err := b.Passed(ctx, v.PassedRequest_builder{Subscriber: "scan", Token: out.GetToken()}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(bad, err)
		}
	}
}

// TestStampedIndexSize compares persisted key and value lengths for one
// generated AddItem. The domain and source lengths match the load trial.
func TestStampedIndexSize(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	sizes := func(flag, domain string) (int, int) {
		t.Helper()
		t.Setenv("FDB_INDEX", flag)
		g, err := open(domain, "cart", domain+"-1", 64)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(handler(g))
		defer srv.Close()
		id := "cart00000001"
		if _, err := command(srv.URL).Execute(t.Context(), item(id, "once", "sku")); err != nil {
			t.Fatal(err)
		}
		prefix, err := fdb.PrefixRange(tuple.Tuple{"dense", domain, domain + "-1"}.Pack())
		if err != nil {
			t.Fatal(err)
		}
		raw, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			return tx.GetRange(prefix, fdb.RangeOptions{Limit: 6}).GetSliceOrPanic(), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		rows := raw.([]fdb.KeyValue)
		if len(rows) != 5 {
			t.Fatalf("expected five keys, got %d", len(rows))
		}
		total, history := 0, 0
		for _, r := range rows {
			total += len(r.Key) + len(r.Value)
			if bytes.Equal(r.Key, g.key("history", id, 1)) {
				history = len(r.Value)
			}
		}
		t.Logf("index=%s keys=%d bytes=%d history=%d", flag, len(rows), total, history)
		return total, history
	}
	a, h := sizes("0", "icpy")
	b, i := sizes("1", "ihsh")
	if i != indexSize || a <= b || a-b != h-i {
		t.Fatal(a, b, h, i)
	}
}
