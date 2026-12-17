//go:build ownerfake

package main

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestOwnerRangeLayout(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	db := &ownerDB{data: map[string][]byte{}}
	g, e := bindLayout(db, t.Name(), "cart", "source", 64, 0)
	if e != nil {
		t.Fatal(e)
	}
	id := "a"
	key := g.key("history", id, 12)
	if !bytes.Equal(key, g.familyKey("history", g.shard(id), id, 12)) {
		t.Fatal("expected history grouped by shard")
	}
	t.Setenv("FDB_RANGE_AUDIT", "0")
	if _, e = bindLayout(db, t.Name(), "cart", "source", 64, 0); e == nil {
		t.Fatal("accepted incompatible layout")
	}
}

func TestOwnerRangeIsolation(t *testing.T) {
	t.Setenv("FDB_RANGE_AUDIT", "1")
	for _, pair := range [][2]string{{"0", "0"}, {"1", "1"}} {
		t.Setenv("FDB_STAMPED", pair[0])
		t.Setenv("FDB_INDEX", pair[1])
		db := &ownerDB{data: map[string][]byte{}}
		if _, e := bindLayout(db, t.Name(), "cart", "source", 64, 0); e == nil || len(db.data) != 0 {
			t.Fatal("invalid combination created a layout", pair)
		}
	}
}

func TestOwnerRangeHeadProbe(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	db := &ownerDB{data: map[string][]byte{}}
	t.Setenv("FDB_RANGE_AUDIT", "0")
	if _, e := bindLayout(db, t.Name(), "cart", "source", 64, 0); e == nil || len(db.data) != 0 {
		t.Fatal("probe without range layout")
	}
	t.Setenv("FDB_RANGE_AUDIT", "1")
	if _, e := bindLayout(db, t.Name(), "cart", "source", 64, 0); e != nil {
		t.Fatal(e)
	}
	t.Setenv("FDB_HEAD_PROBE", "0")
	if _, e := bindLayout(db, t.Name(), "cart", "source", 64, 0); e == nil {
		t.Fatal("mixed writers")
	}
}

func TestOwnerRangeUncertainFirstDecision(t *testing.T) {
	g, db := fixture()
	g.stamped, g.rangeAudit, g.headProbe, g.generation = true, true, true, 0
	db.unknown = "committed"
	req := decision("cart", "first", 0, 0)
	out, e := g.CommitDecision(t.Context(), req)
	if e != nil || !out.GetReplayed() || len(db.attempts) != 2 {
		t.Fatal(out, e, len(db.attempts))
	}
	first, retry := db.attempts[0], db.attempts[1]
	head := string(g.key("head", "cart"))
	outcome := string(g.key("outcome", "cart", "first"))
	if len(first.Reads) != 1 || !first.Reads[head] || first.Writes[head] == nil || first.Writes[outcome] == nil {
		t.Fatal("first decision must conflict on head and write both keys")
	}
	if !retry.Reads[head] || !retry.Reads[outcome] || len(retry.Writes) != 0 {
		t.Fatal("retry did not replay saved outcome")
	}
}

func TestOwnerRangeExact(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_EXACT_AUDIT", "1")
	_, db := fixture()
	g, e := bindLayout(db, t.Name(), "cart", "source", 64, 0)
	if e != nil {
		t.Fatal(e)
	}
	opts := g.auditOptions()
	if opts.Limit != 256 || opts.Mode != fdb.StreamingModeExact {
		t.Fatal(opts)
	}
}

type rangeTransactions struct {
	*ownerDB
	calls int
	retry func()
}

func (db *rangeTransactions) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	db.calls++
	if db.retry != nil {
		if _, e := fn(db.begin()); e != nil {
			return nil, e
		}
		db.retry()
		db.retry = nil
	}
	return fn(db.begin())
}

func TestOwnerRangeReadVersion(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_SHARD_READ", "1")
	db := &rangeTransactions{ownerDB: &ownerDB{data: map[string][]byte{}}}
	g, e := bindLayout(db, t.Name(), "cart", "source", 1, 0)
	if e != nil {
		t.Fatal(e)
	}
	var last string
	for i := 1; i <= 257; i++ {
		stamp := tuple.Versionstamp{UserVersion: uint16(i)}
		last = string(g.key("log", 0, stamp))
		value, e := proto.Marshal(v.ClusterRecord_builder{StreamId: "cart", Version: uint64(i), Event: v.DecidedEvent_builder{EventCase: "added"}.Build()}.Build())
		if e != nil {
			t.Fatal(e)
		}
		db.data[last] = value
		db.data[string(g.key("history", "cart", uint64(i)))] = append(stamp.Bytes(), value...)
	}
	db.calls = 0
	lastReads := 0
	db.observe = func(key string, waited bool) {
		if key == last && !waited {
			lastReads++
		}
	}
	g.auditPause = func() {
		g.auditPause = nil
		if lastReads != 1 {
			t.Fatalf("second log page requested %d times before first pause", lastReads)
		}
	}
	if prefix, e := g.auditRanges(0, 257, last); e != nil || prefix.n != 257 || db.calls != 1 {
		t.Fatal("shard read", db.calls, prefix, e)
	}
	if lastReads != 1 {
		t.Fatalf("read second log page %d times", lastReads)
	}
	db.observe = nil
	boundary := string(g.key("log", 0, tuple.Versionstamp{UserVersion: 256}))
	if prefix, e := g.auditRanges(0, 256, boundary); e != nil || prefix.n != 256 {
		t.Fatal("full final page", prefix, e)
	}
	synctest.Test(t, func(t *testing.T) {
		db.calls = 0
		g.auditPause = func() { g.auditPause = nil; time.Sleep(time.Second) }
		if prefix, e := g.auditRanges(0, 257, last); e != nil || prefix.n != 257 || db.calls != 5 {
			t.Fatal("fallback", db.calls, prefix, e)
		}
	})
	db.retry = func() { delete(db.data, string(g.key("history", "cart", 257))) }
	if prefix, e := g.auditRanges(0, 257, last); e == nil || prefix.n != 0 {
		t.Fatal("accepted stale retry", prefix, e)
	}
}

func TestOwnerRangeHistoryIdentity(t *testing.T) {
	g, db := fixture()
	g.generation, g.stamped, g.rangeAudit = 0, true, true
	var last string
	ids := []string{"a\x00b", "a", "a\x00", "a\x00b"}
	versions := []uint64{1, 1, 1, 256}
	for i, id := range ids {
		stamp := tuple.Versionstamp{UserVersion: uint16(i)}
		last = string(g.key("log", 0, stamp))
		value, e := proto.Marshal(v.ClusterRecord_builder{StreamId: id, Version: versions[i], Event: v.DecidedEvent_builder{EventCase: "added"}.Build()}.Build())
		if e != nil {
			t.Fatal(e)
		}
		db.data[last] = value
		db.data[string(g.key("history", id, versions[i]))] = append(stamp.Bytes(), value...)
	}
	check := func(want bool) {
		t.Helper()
		prefix, e := g.auditRanges(0, uint64(len(ids)), last)
		if (prefix.n == uint64(len(ids))) != want || (e == nil) != want {
			t.Fatal(prefix, e)
		}
	}
	check(true)
	key := string(g.key("history", ids[0], versions[0]))
	saved := db.data[key]
	for _, i := range []int{0, 11, len(saved) - 1} {
		saved[i] ^= 1
		check(false)
		saved[i] ^= 1
	}
	db.data[key] = saved[:11]
	check(false)
	db.data[key] = saved
	check(true)
}

func TestOwnerLogStamp(t *testing.T) {
	g, _ := fixture()
	g.shards, g.generation, g.stamped = 1, 0, true
	prefix := g.key("log", 0)
	stamp := tuple.Versionstamp{TransactionVersion: [10]byte{0, 1, 2, 255, 4, 5, 6, 7, 8, 9}, UserVersion: 65535}
	key := g.key("log", 0, stamp)
	raw, err := proto.Marshal(v.ClusterRecord_builder{StreamId: "cart", Version: 1, Event: v.DecidedEvent_builder{EventCase: "added"}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	decode := func(k fdb.Key) (tuple.Versionstamp, error) {
		return g.decodeLogRow(0, prefix, fdb.KeyValue{Key: k, Value: raw}, new(v.ClusterRecord))
	}
	if s, e := decode(key); e != nil || s != stamp {
		t.Fatal(s, e)
	}
	other := bytes.Clone(key)
	other[0] ^= 1
	wrong := bytes.Clone(key)
	wrong[len(prefix)] ^= 1
	for _, bad := range []fdb.Key{other, wrong, append(bytes.Clone(key), 0), key[:len(key)-1], prefix, nil} {
		if _, e := decode(bad); e == nil {
			t.Fatalf("accepted malformed log key %x", bad)
		}
	}
}

// The size limit can be hit after requesting another log page. That
// pending result must not be consumed as the first page of history.
func TestOwnerRangeByteLimit(t *testing.T) {
	g, db := fixture()
	g.shards, g.generation, g.stamped, g.rangeAudit, g.shardRead = 1, 0, true, true, true
	var last string
	for i := 1; i <= 513; i++ {
		stamp := tuple.Versionstamp{UserVersion: uint16(i)}
		last = string(g.key("log", 0, stamp))
		data, e := proto.Marshal(v.ClusterRecord_builder{StreamId: "wide", Version: uint64(i), Event: v.DecidedEvent_builder{EventCase: "added", Data: make([]byte, 24<<10)}.Build()}.Build())
		if e != nil {
			t.Fatal(e)
		}
		db.data[last] = data
		db.data[string(g.key("history", "wide", uint64(i)))] = append(stamp.Bytes(), data...)
	}
	prefix, e := g.auditRanges(0, 513, last)
	if e != nil || prefix.n <= 256 || prefix.n >= 512 || uint64(prefix.last.UserVersion) != prefix.n {
		t.Fatal(prefix, e)
	}
	delete(db.data, string(g.key("history", "wide", prefix.n)))
	if _, e = g.auditRanges(0, 513, last); e == nil {
		t.Fatal("accepted missing last prefix record")
	}
}
