//go:build ownerfake

package main

import (
	"bytes"
	"fmt"
	"maps"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// ownerDB models only point conflicts with changed values. A hook may run
// another transaction between the callback and validation.
type ownerDB struct {
	observe       func(string, bool)
	data          map[string][]byte
	attempts      []fdb.Transaction
	before        func()
	unknown       string
	afterLoss     func()
	allowSnapshot bool
}

func (db *ownerDB) begin() fdb.Transaction {
	return fdb.Transaction{Observe: db.observe, AllowSnapshot: db.allowSnapshot, Data: maps.Clone(db.data), Writes: map[string][]byte{}, Reads: map[string]bool{}}
}
func (db *ownerDB) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	return fn(db.begin())
}
func (db *ownerDB) Transact(fn func(fdb.Transaction) (any, error)) (any, error) {
retry:
	for range 4 {
		tx := db.begin()
		db.attempts = append(db.attempts, tx)
		result, err := fn(tx)
		if err != nil {
			return nil, err
		}
		if hook := db.before; hook != nil {
			db.before = nil
			hook()
		}
		for key := range tx.Reads {
			if !bytes.Equal(tx.Data[key], db.data[key]) {
				continue retry
			}
		}
		lost := db.unknown
		db.unknown = ""
		if lost != "absent" {
			maps.Copy(db.data, tx.Writes)
		}
		if lost != "" {
			if db.afterLoss != nil {
				db.afterLoss()
			}
			continue
		}
		return result, nil
	}
	panic("retry loop")
}

func fixture() (*gateway, *ownerDB) {
	db := &ownerDB{data: map[string][]byte{}}
	return &gateway{db: db, domain: "test", typ: "cart", source: "A", shards: 1, now: time.Now, generation: 7}, db
}

func TestOwnerMissing(t *testing.T) {
	g, db := fixture()
	r := decision("a", "first", 0, 1)
	out, err := g.CommitDecision(t.Context(), r)
	if out != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition || len(db.data) != 0 {
		t.Fatal(out, err, db.data)
	}
	g.generation = 0
	if _, err = g.CommitDecision(t.Context(), r); err != nil {
		t.Fatal(err)
	}
}

func TestOwnerOrders(t *testing.T) {
	for _, batch := range []bool{false, true} {
		for _, kind := range []string{"append", "empty", "reject"} {
			for _, order := range []string{"freeze", "write", "absent", "committed", "upgrade", "return"} {
				t.Run(fmt.Sprintf("batch=%t/%s/%s", batch, kind, order), func(t *testing.T) {
					checkOwnerOrder(t, batch, kind, order)
				})
			}
		}
	}
}

func checkOwnerOrder(t *testing.T, batch bool, kind, order string) {
	g, db := fixture()
	r := decision("a", "first", 0, 0)
	if kind == "append" {
		r = decision("a", "first", 0, 1)
	}
	if kind == "reject" {
		r.SetRejection([]byte("no"))
	}
	route := g.route("a")
	if err := g.register(route); err != nil {
		t.Fatal(err)
	}
	if batch {
		g.writes = newBatcher(g, 8)
		defer g.writes.close()
	}
	key := string(g.guardKey(route))
	db.attempts = nil
	freeze := func() {
		if err := g.freeze(route); err != nil {
			t.Error(err)
		}
	}
	switch order {
	case "freeze":
		db.before = freeze
	case "absent", "committed":
		db.unknown = order
	case "upgrade", "return":
		db.before = func() {
			next := route
			if order == "return" {
				next.source = "A2"
			} else {
				next.generation++
			}
			db.data[key] = next.encode(true)
		}
	}
	out, err := g.CommitDecision(t.Context(), r)
	if order == "freeze" || order == "upgrade" || order == "return" {
		if out != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition || len(db.data) != 1 {
			t.Fatal(out, err, db.data)
		}
		if len(db.attempts) < 2 || !db.attempts[0].Reads[key] || !db.attempts[len(db.attempts)-1].Reads[key] {
			t.Fatal("missing retry guard")
		}
		return
	}
	if err != nil || out.GetReplayed() != (order == "committed") || !bytes.Equal(out.GetRejection(), r.GetRejection()) {
		t.Fatal(out, err)
	}
	want := 2
	if kind == "append" {
		want = 6
		if out.GetToken() != g.position(0, 1) {
			t.Fatal(out)
		}
	} else if out.GetToken() != "" {
		t.Fatal(out)
	}
	if len(db.data) != want {
		t.Fatal(db.data)
	}
	if order != "write" && (len(db.attempts) != 2 || !db.attempts[1].Reads[key]) {
		t.Fatal("missing second attempt")
	}
	r.SetExpectedVersion(99)
	again, err := g.CommitDecision(t.Context(), r)
	if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
		t.Fatal(again, err)
	}
	r.SetPayload(nil)
	if _, err = g.CommitDecision(t.Context(), r); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	sealed := maps.Clone(db.data)
	freeze()
	delete(sealed, key)
	if !maps.EqualFunc(sealed, withoutGuard(db.data, key), bytes.Equal) {
		t.Fatal("freeze changed data")
	}
	if _, err = g.CommitDecision(t.Context(), r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	r.SetPayload([]byte("first"))
	if _, err = g.CommitDecision(t.Context(), r); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	if g.register(route) == nil || g.freeze(route) == nil {
		t.Fatal("retired guard reused")
	}
}

func withoutGuard(data map[string][]byte, key string) map[string][]byte {
	copy := maps.Clone(data)
	delete(copy, key)
	return copy
}

func TestOwnerGroup(t *testing.T) {
	g, db := fixture()
	a, b := g.route("a"), g.route("b")
	if a.bucket == b.bucket || g.register(a) != nil || g.register(b) != nil {
		t.Fatal("setup")
	}
	old := decision("a", "old", 0, 1)
	if _, err := g.CommitDecision(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	reqs := []*v.CommitDecisionRequest{decision("c", "new", 0, 2), old, decision("b", "new", 0, 1)}
	if err := g.register(g.route("c")); err != nil {
		t.Fatal(err)
	}
	db.before = func() {
		if err := g.freeze(b); err != nil {
			t.Fatal(err)
		}
	}
	before := maps.Clone(db.data)
	for i, res := range g.commitGroup(0, reqs) {
		if res.out != nil || connect.CodeOf(res.err) != connect.CodeFailedPrecondition {
			t.Fatal(i, res)
		}
	}
	key := string(g.guardKey(b))
	if !maps.EqualFunc(withoutGuard(before, key), withoutGuard(db.data, key), bytes.Equal) {
		t.Fatal("partial reservation")
	}
	if out, err := g.CommitDecision(t.Context(), reqs[0]); err != nil || out.GetToken() != g.position(0, 3) {
		t.Fatal(out, err)
	}
}

func TestOwnerCorruption(t *testing.T) {
	g, db := fixture()
	r := g.route("a")
	key := string(g.guardKey(r))
	other := g.route("b")
	stale := r
	stale.generation--
	if g.register(stale) == nil || len(db.data) != 0 {
		t.Fatal("registered stale route")
	}
	for _, raw := range [][]byte{{}, {1}, append(r.encode(true), 0), other.encode(true), stale.encode(true), r.encode(false)} {
		db.data[key] = raw
		if g.register(r) == nil || g.freeze(r) == nil {
			t.Fatal("overwrote guard")
		}
		_, err := g.CommitDecision(t.Context(), decision("a", "x", 0, 1))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || len(db.data) != 1 || !bytes.Equal(db.data[key], raw) {
			t.Fatal(raw, err)
		}
	}
}

func TestOwnerLostGroupReply(t *testing.T) {
	for _, lost := range []string{"absent", "committed"} {
		g, db := fixture()
		a, b := g.route("a"), g.route("b")
		if g.register(a) != nil || g.register(b) != nil {
			t.Fatal("setup")
		}
		db.unknown = lost
		db.afterLoss = func() {
			if err := g.freeze(b); err != nil {
				t.Fatal(err)
			}
		}
		reqs := []*v.CommitDecisionRequest{decision("a", "one", 0, 1), decision("b", "two", 0, 1)}
		for _, res := range g.commitGroup(0, reqs) {
			if res.out != nil || connect.CodeOf(res.err) != connect.CodeFailedPrecondition {
				t.Fatal(lost, res)
			}
		}
		for i, r := range reqs {
			raw := db.data[string(g.key("outcome", r.GetStreamId(), r.GetCommandId()))]
			out, err := saved(raw, r.GetCommand(), r.GetPayload())
			if err != nil || (lost == "absent" && out != nil) || (lost == "committed" && out.GetToken() != g.position(0, uint64(i+1))) {
				t.Fatal(lost, out, err)
			}
		}
		lookup := v.LookupDecisionRequest_builder{StreamId: "b", CommandId: "two", Command: "add", Payload: []byte("two")}.Build()
		if _, err := g.LookupDecision(t.Context(), lookup); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal(err)
		}
		if _, err := g.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamId: "b"}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal(err)
		}
	}
}

func TestOwnerLayout(t *testing.T) {
	for _, generation := range []uint64{0, 7} {
		_, db := fixture()
		attach := func(n uint64) (*gateway, error) { return bindLayout(db, "test", "cart", "A", 1, n) }
		if _, err := attach(generation); err != nil {
			t.Fatal(err)
		}
		if _, err := attach(7 - generation); err == nil {
			t.Fatal("mixed layouts")
		}
		if generation == 0 {
			continue
		}
		g, err := attach(7)
		if err != nil || g.register(g.route("a")) != nil {
			t.Fatal("guarded reopen", err)
		}
		stale, err := attach(6)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = stale.CommitDecision(t.Context(), decision("a", "cmd", 0, 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal(err)
		}
	}
}

func TestOwnerMixedReplay(t *testing.T) {
	g, db := fixture()
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := g.register(g.route(id)); err != nil {
			t.Fatal(err)
		}
	}
	old := decision("a", "first", 0, 1)
	changed := decision("b", "first", 0, 0)
	for _, r := range []*v.CommitDecisionRequest{old, changed} {
		if _, err := g.CommitDecision(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	changed.SetCommand("other")
	db.unknown = "committed"
	got := g.commitGroup(0, []*v.CommitDecisionRequest{old, changed, decision("c", "first", 0, 2), decision("d", "first", 1, 1)})
	if len(got) != 4 || !got[0].out.GetReplayed() || got[0].out.GetToken() != g.position(0, 1) || connect.CodeOf(got[1].err) != connect.CodeInvalidArgument || !got[2].out.GetReplayed() || got[2].out.GetToken() != g.position(0, 3) || connect.CodeOf(got[3].err) != connect.CodeAborted {
		t.Fatal(got)
	}
}

func TestOwnerIncompatibleLayout(t *testing.T) {
	other := 1
	if denseLayout == 1 {
		other = 3
	}
	_, db := fixture()
	db.data[string(tuple.Tuple{"dense", "layout", "shop"}.Pack())] = tuple.Tuple{other, "cart", "shop-1", 64}.Pack()
	db.data[string(tuple.Tuple{"dense", "source", "shop-1"}.Pack())] = []byte("shop")
	if _, err := bindLayout(db, "shop", "cart", "shop-1", 64, 0); err == nil {
		t.Fatal("opened a different key layout")
	}
}

type countedHistory struct {
	*ownerDB
	ranges int
}

type historyReader struct {
	fdb.ReadTransaction
	db *countedHistory
}

func (r historyReader) GetRange(bounds interface{}, opts fdb.RangeOptions) fdb.RangeResult {
	r.db.ranges++
	return r.ReadTransaction.GetRange(bounds, opts)
}

func (db *countedHistory) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	return fn(historyReader{db.begin(), db})
}

func TestOwnerEmptyHistory(t *testing.T) {
	g, db := fixture()
	g.generation = 0
	h := &countedHistory{ownerDB: db}
	g.db = h
	read := func(after, through uint64, n, ranges int, want connect.Code) {
		t.Helper()
		out, err := g.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamId: "a", AfterVersion: after, ThroughVersion: through}.Build())
		if (want == 0 && (err != nil || len(out.GetRecords()) != n || out.GetThroughVersion() != after+uint64(n))) || (want != 0 && connect.CodeOf(err) != want) || h.ranges != ranges {
			t.Fatalf("out=%v err=%v ranges=%d", out, err, h.ranges)
		}
	}
	read(0, 0, 0, 0, 0)
	read(1, 1, 0, 0, connect.CodeOutOfRange)
	if _, err := g.CommitDecision(t.Context(), decision("a", "once", 0, 1)); err != nil {
		t.Fatal(err)
	}
	read(1, 0, 0, 0, 0)
	read(0, 1, 1, 1, 0)
}
