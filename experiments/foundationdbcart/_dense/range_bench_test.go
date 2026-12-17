//go:build ownerfake

package main

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

// BenchmarkRangeComparison isolates comparison and decoding from FDB calls.
func BenchmarkRangeComparison(b *testing.B) {
	const count = 16384
	g, _ := fixture()
	g.shards, g.generation, g.stamped, g.rangeAudit = 1, 0, true, true
	rows := make([]fdb.KeyValue, 0, 2*count)
	var last string
	for i := 1; i <= count; i++ {
		id := fmt.Sprintf("cart%08d", i*7919%count)
		stamp := tuple.Versionstamp{UserVersion: uint16(i)}
		log := g.key("log", 0, stamp)
		last = string(log)
		value, err := proto.Marshal(v.ClusterRecord_builder{
			StreamId: id, Version: 1, Command: "urdrtest.load.v1.AddItemRequest", RecordedMicros: 1797397278000000,
			Event: v.DecidedEvent_builder{EventCase: "added", Data: []byte(id)}.Build(),
		}.Build())
		if err != nil {
			b.Fatal(err)
		}
		rows = append(rows, fdb.KeyValue{Key: log, Value: value}, fdb.KeyValue{Key: g.key("history", id, uint64(1)), Value: append(stamp.Bytes(), value...)})
	}
	slices.SortFunc(rows, func(a, b fdb.KeyValue) int { return bytes.Compare(a.Key, b.Key) })
	index := func(k fdb.Key) int {
		i, _ := slices.BinarySearchFunc(rows, k, func(row fdb.KeyValue, key fdb.Key) int { return bytes.Compare(row.Key, key) })
		return i
	}
	read := func(begin, end fdb.Key, _ int) ([]fdb.KeyValue, error) {
		i := index(begin)
		return rows[i:min(i+256, index(end))], nil
	}
	b.ReportAllocs()
	for b.Loop() {
		if checked, err := g.compareRanges(0, count, last, read); err != nil || checked.n != count {
			b.Fatal(checked, err)
		}
	}
}
