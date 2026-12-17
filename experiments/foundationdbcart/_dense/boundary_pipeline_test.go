//go:build ownerfake && boundarypipeline

package main

import (
	"bytes"
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

func (g *gateway) pipelinePage(tx fdb.ReadTransaction, records []*v.ClusterRecord) ([]*v.ClusterRecord, error) {
	// Keep the first probe isolated so adjacent cuts never read ahead.
	type probe struct {
		index int
		value fdb.FutureByteSlice
	}
	seen := make(map[string]bool)
	next, width := 0, 1
	for next < len(records) {
		var pending [4]probe
		count := 0
		for next < len(records) && count < width {
			i := next
			next++
			r := records[i]
			id := r.GetStreamId()
			if seen[id] {
				continue
			}
			seen[id] = true
			if i == 0 || r.GetVersion() == 1 {
				continue
			}
			pending[count] = probe{i, tx.Get(g.key("history", id, r.GetVersion()-1))}
			count++
		}
		for _, p := range pending[:count] {
			r := records[p.index]
			prev := new(v.ClusterRecord)
			if proto.Unmarshal(p.value.MustGet(), prev) != nil || prev.GetStreamId() != r.GetStreamId() || prev.GetVersion() != r.GetVersion()-1 || !prev.HasEvent() {
				return nil, gap()
			}
			source, _, err := store.PositionSource(prev.GetPosition())
			if err != nil || source == "" {
				return nil, gap()
			}
			if source != g.source {
				return records[:p.index], nil
			}
		}
		width = len(pending)
	}
	return records, nil
}

type readTrace struct {
	fdb.Transaction
	keys                               []string
	waves, waits, keyBytes, valueBytes int
	issuing                            bool
}

type tracedRead struct {
	fdb.FutureByteSlice
	trace *readTrace
	index int
}

func (r *readTrace) Get(k fdb.KeyConvertible) fdb.FutureByteSlice {
	if !r.issuing {
		r.waves++
		r.issuing = true
	}
	key := string(k.FDBKey())
	r.keyBytes += len(key)
	r.valueBytes += len(r.Data[key])
	r.keys = append(r.keys, key)
	return tracedRead{r.Transaction.Get(k), r, len(r.keys) - 1}
}

func (f tracedRead) MustGet() []byte {
	if f.index != f.trace.waits {
		panic("out of order")
	}
	f.trace.issuing = false
	f.trace.waits++
	return f.FutureByteSlice.MustGet()
}

func TestOwnerPipelinePages(t *testing.T) {
	for _, n := range []int{0, 1, 16, 18, 31} {
		for _, size := range []int{1, 4096} {
			t.Run(fmt.Sprintf("incoming=%d/data=%d", n, size), func(t *testing.T) {
				comparePipeline(t, n, size)
			})
		}
	}
}

func comparePipeline(t *testing.T, n, size int) {
	g, _, _, reqs := boundaryFixture(t, n, size)
	db := g.db.(*ownerDB)
	after := uint64(pageSize - n)
	end := after + pageSize
	var candidates, candidateBytes, gets, waves, unused, extraKeys, extraValues int
	for after < end {
		tx := db.begin()
		copies := &readTrace{Transaction: tx}
		page, err := g.prefix(copies, 0, after, end)
		if err != nil || copies.waves != 1 || copies.waits != len(page) || len(copies.keys) != len(page) {
			t.Fatal(err, copies.waves, copies.waits)
		}
		candidates += len(page)
		candidateBytes += copies.valueBytes
		serial := &readTrace{Transaction: tx}
		want, err := g.movePage(serial, page)
		if err != nil {
			t.Fatal(err)
		}
		window := &readTrace{Transaction: db.begin()}
		got, err := g.pipelinePage(window, page)
		k := serial.waits
		w := 0
		if k > 0 {
			w = 1 + (k+2)/4
		}
		count := min(len(page)-1, 1+4*max(w-1, 0))
		if err != nil || len(got) != len(want) || serial.waves != k || window.waits != k || window.waves != w || len(window.keys) != count {
			t.Fatal(err, len(got), len(want), k, window.waits, window.waves, len(window.keys))
		}
		gets += count
		waves += w
		unused += count - k
		extraKeys += window.keyBytes - serial.keyBytes
		extraValues += window.valueBytes - serial.valueBytes
		p := takeBatch(t, g, "cost", len(want))
		ticket := retryTicket(t, p)
		if ticket.After != after || ticket.End != after+uint64(len(want)) {
			t.Fatal(ticket)
		}
		reads := db.attempts[len(db.attempts)-1].Reads
		for i, r := range page {
			id := reqs[pageSize-len(page)+i].GetStreamId()
			if r.GetStreamId() != id || !reads[string(g.key("history", id, 2))] || reads[string(g.key("history", id, 1))] != (i > 0 && i <= count) {
				t.Fatal("conflicts", i)
			}
			if i > 0 && i <= count && window.keys[i-1] != string(g.key("history", id, 1)) {
				t.Fatal("issue order", i)
			}
			if i < len(want) && (!proto.Equal(got[i], want[i]) || !proto.Equal(p.GetRecords()[i], want[i])) {
				t.Fatal(i)
			}
		}
		checkAck(t, g, "cost", p.GetGrantId(), 0)
		after = ticket.End
	}
	if candidates != 32+n*(n+1)/2 || gets-unused != 31 {
		t.Fatal(candidates, gets, unused)
	}
	t.Logf("copies %d values %d predecessor Gets %d waves %d unused %d extra key/value %d/%d", candidates, candidateBytes, gets, waves, unused, extraKeys, extraValues)
}

func TestOwnerPipelineDamage(t *testing.T) {
	g, _, _, reqs := boundaryFixture(t, 16, 1)
	db := g.db.(*ownerDB)
	key := func(i, v int) string { return string(g.key("history", reqs[i].GetStreamId(), v)) }
	lane := string(g.key("lane", "cost", 0))
	before := bytes.Clone(db.data[lane])
	fail := func() {
		_, err := g.Pull(t.Context(), v.PullRequest_builder{Subscriber: "cost"}.Build())
		if connect.CodeOf(err) != connect.CodeDataLoss || !bytes.Equal(before, db.data[lane]) {
			t.Fatal(err)
		}
	}
	for _, pair := range [][2]int{{15, 1}, {16, 1}, {31, 2}} {
		k := key(pair[0], pair[1])
		saved := db.data[k]
		for _, bad := range [][]byte{nil, {0xff}, db.data[key(0, pair[1])]} {
			db.data[k] = bad
			fail()
			if pair[1] == 2 && db.attempts[len(db.attempts)-1].Reads[key(1, 1)] {
				t.Fatal("classified before copy validation")
			}
		}
		db.data[k] = saved
	}
	saved := db.data[key(16, 1)]
	db.before = func() { delete(db.data, key(16, 1)) }
	fail()
	db.data[key(16, 1)] = saved
	// A speculative row after the cut cannot invalidate this grant.
	db.data[key(17, 1)] = []byte{0xff}
	p := takeBatch(t, g, "cost", 16)
	active := bytes.Clone(db.data[lane])
	last := key(15, 2)
	copyValue := db.data[last]
	delete(db.data, last)
	checkAck(t, g, "cost", p.GetGrantId(), connect.CodeDataLoss)
	if !bytes.Equal(active, db.data[lane]) {
		t.Fatal("partial Ack")
	}
	db.data[last] = copyValue
	checkAck(t, g, "cost", p.GetGrantId(), 0)
}
