//go:build denseprofile || densesystem

package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/jackc/pgx/v5/pgxpool"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

func reconcile[T any](t *testing.T, g *gateway, db *pgxpool.Pool, tokens map[string]string, names map[string]T) {
	t.Helper()
	raw, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.GetRange(tuple.Tuple{"dense", g.domain, g.source}, fdb.RangeOptions{}).GetSliceOrPanic(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string][]byte{}
	for _, kv := range raw.([]fdb.KeyValue) {
		rows[string(kv.Key)] = kv.Value
	}
	take := func(k fdb.Key) []byte {
		b, ok := rows[string(k)]
		if !ok {
			t.Fatalf("missing %x", []byte(k))
		}
		delete(rows, string(k))
		return b
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(load.ItemAdded_builder{Sku: "sku", Quantity: 2}.CartEvent())
	if err != nil {
		t.Fatal(err)
	}
	tails := map[int]uint64{}
	for id, token := range tokens {
		j := g.shard(id)
		tails[j]++
		if h, e := number(take(g.key("head", id))); e != nil || h != 1 {
			t.Fatal(id, h, e)
		}
		req := item(id, "", "sku")
		data, e := proto.MarshalOptions{Deterministic: true}.Marshal(req)
		if e != nil {
			t.Fatal(e)
		}
		digest := sha256.Sum256(data)
		cmd := string(req.ProtoReflect().Descriptor().FullName())
		out, e := saved(take(g.key("outcome", id, "app/once")), cmd, digest[:])
		if e != nil || out == nil || out.GetToken() != token || out.GetVersion() != 1 || len(out.GetRejection()) != 0 {
			t.Fatal(id, out, e)
		}
	}
	for j, n := range tails {
		if h, e := number(take(g.key("counter", j))); e != nil || h != n {
			t.Fatal(j, h, n, e)
		}
		for q := uint64(1); q <= n; q++ {
			b := take(g.key("log", j, q))
			rec := new(v.ClusterRecord)
			if e := proto.Unmarshal(b, rec); e != nil {
				t.Fatal(e)
			}
			id := rec.GetStreamId()
			if g.shard(id) != j || tokens[id] != g.position(j, q) || rec.GetPosition() != tokens[id] || rec.GetVersion() != 1 || !bytes.Equal(b, take(g.key("history", id, 1))) || !bytes.Equal(payload, rec.GetEvent().GetData()) {
				t.Fatal(j, q, rec)
			}
		}
		for name := range names {
			l, e := readLane(take(g.key("lane", name, j)))
			if e != nil || l.Active != nil || l.Checkpoint != n {
				t.Fatal(name, j, l, e)
			}
		}
	}
	if len(rows) != 0 {
		t.Fatal("extra keys", len(rows))
	}
	for name := range names {
		r, e := db.Query(t.Context(), "SELECT cart,position,version,payload FROM receipts WHERE projection=$1", name)
		if e != nil {
			t.Fatal(e)
		}
		count := 0
		for r.Next() {
			var id, pos string
			var version int
			var b []byte
			if e = r.Scan(&id, &pos, &version, &b); e != nil || version != 1 || pos == "" || tokens[id] != pos || !bytes.Equal(b, payload) {
				t.Fatal(name, id, pos, e)
			}
			count++
		}
		if r.Err() != nil || count != len(tokens) {
			t.Fatal(name, count, r.Err())
		}
		var units int
		if e = db.QueryRow(t.Context(), "SELECT units FROM totals WHERE projection=$1", name).Scan(&units); e != nil || units != count*2 {
			t.Fatal(name, units, e)
		}
		fmt.Println("AUDIT", name, count, units, len(tails))
	}
}
