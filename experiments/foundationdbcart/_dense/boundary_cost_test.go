//go:build ownerfake && boundarycost

package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

// marker binds the classification to the immutable key. It cannot attest
// to the continued existence of the separately stored predecessor.
func marker(key fdb.Key, imported bool) []byte {
	flag := byte(0)
	if imported {
		flag = 1
	}
	h := sha256.Sum256(append(bytes.Clone(key), flag))
	return append([]byte{flag}, h[:8]...)
}

func setMarker(tx fdb.Transaction, key fdb.Key, imported bool) {
	tx.Set(key, marker(key, imported))
}

func (g *gateway) markerPage(tx fdb.ReadTransaction, records []*v.ClusterRecord) ([]*v.ClusterRecord, error) {
	seen := map[string]bool{}
	for i, r := range records {
		id, n := r.GetStreamId(), r.GetVersion()
		if seen[id] {
			continue
		}
		seen[id] = true
		if i == 0 || n == 1 {
			continue
		}
		key := g.key("mark", id, n-1)
		raw := tx.Get(key).MustGet()
		if bytes.Equal(raw, marker(key, true)) {
			return records[:i], nil
		}
		if !bytes.Equal(raw, marker(key, false)) {
			return nil, gap()
		}
	}
	return records, nil
}

func TestOwnerBoundaryCostMissing(t *testing.T) {
	a, _, _, _ := oppositeMoves(t)
	a.moveBoundary = true
	db := a.db.(*ownerDB)
	key := a.key("mark", "z", 1)
	bad := bytes.Clone(db.data[string(key)])
	bad[0] ^= 1
	for _, raw := range [][]byte{nil, {}, bad, marker(a.key("mark", "a", 1), false)} {
		db.data[string(key)] = raw
		_, err := a.Pull(t.Context(), v.PullRequest_builder{Subscriber: "missing"}.Build())
		if connect.CodeOf(err) != connect.CodeDataLoss || db.data[string(a.key("lane", "missing", 0))] != nil {
			t.Fatal("accepted missing or damaged marker", err)
		}
	}
}

// A counterexample to replacing the history check, even with intact markers.
func TestOwnerBoundaryCostReject(t *testing.T) {
	a, _, _, _ := oppositeMoves(t)
	db := a.db.(*ownerDB)
	for _, raw := range [][]byte{nil, {0xff}, db.data[string(a.key("history", "a", 1))]} {
		db.data[string(a.key("history", "z", 1))] = raw
		tx := db.begin()
		page, err := a.prefix(tx, 0, 0, 2)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = a.movePage(tx, page); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(err)
		}
		if got, err := a.markerPage(tx, page); err != nil || len(got) != 1 {
			t.Fatal(got, err)
		}
	}
}

type evidenceCost struct{ ops, keys, values int }
type evidenceReader struct {
	fdb.ReadTransaction
	cost *evidenceCost
}

func (r evidenceReader) Get(k fdb.KeyConvertible) fdb.FutureByteSlice {
	f := r.ReadTransaction.Get(k)
	r.cost.ops++
	r.cost.keys += len(k.FDBKey())
	r.cost.values += len(f.MustGet())
	return f
}

func TestOwnerBoundaryCostPages(t *testing.T) {
	for _, n := range []int{0, 1, 31} {
		for _, size := range []int{1, 4096} {
			t.Run(fmt.Sprintf("incoming=%d/data=%d", n, size), func(t *testing.T) { comparePages(t, n, size) })
		}
	}
}

func comparePages(t *testing.T, incoming, size int) {
	old, g, src, reqs := boundaryFixture(t, incoming, size)
	db := g.db.(*ownerDB)
	local := pageSize - incoming
	var hist, compact evidenceCost
	writes := pairedWrites(t, g)
	sourceWrites := pairedWrites(t, src)
	if sourceWrites.ops != incoming || writes.ops != 2*pageSize {
		t.Fatal(sourceWrites, writes)
	}
	grants := 0
	end := uint64(local + pageSize)
	for after := uint64(local); after < end; {
		tx := db.begin()
		page, err := old.prefix(tx, 0, after, end)
		if err != nil {
			t.Fatal(err)
		}
		want, err := old.movePage(evidenceReader{tx, &hist}, page)
		if err != nil {
			t.Fatal(err)
		}
		got, err := old.markerPage(evidenceReader{tx, &compact}, page)
		if err != nil || len(got) != len(want) {
			t.Fatal(err, len(got), len(want))
		}
		if grants == 0 {
			t.Logf("first history %v marker %v", hist, compact)
		}
		p := takeBatch(t, old, "cost", len(want))
		ticket := retryTicket(t, p)
		if ticket.After != after || ticket.End != after+uint64(len(want)) {
			t.Fatal(ticket)
		}
		for i, r := range want {
			if !proto.Equal(got[i], r) || !proto.Equal(p.GetRecords()[i], r) || r.GetStreamId() != reqs[int(after)-local+i].GetStreamId() {
				t.Fatal(i)
			}
		}
		checkAck(t, old, "cost", p.GetGrantId(), 0)
		grants++
		after = ticket.End
	}
	if grants != incoming+1 || hist.ops != 31 || compact.ops != hist.ops || compact.values >= hist.values {
		t.Fatal(hist, compact)
	}
	t.Logf("grants %d history %v marker %v destination sets %v source sets %v", grants, hist, compact, writes, sourceWrites)
}

func pairedWrites(t *testing.T, g *gateway) evidenceCost {
	t.Helper()
	db := g.db.(*ownerDB)
	var writes evidenceCost
	for _, tx := range db.attempts {
		for key, value := range tx.Writes {
			suffix, ok := bytes.CutPrefix([]byte(key), g.key("history"))
			if !ok {
				continue
			}
			k := append(g.key("mark"), suffix...)
			if len(tx.Writes[string(k)]) != 9 || len(value) == 0 {
				t.Fatal("unpaired history")
			}
			writes.ops++
			writes.keys += len(k)
			writes.values += len(tx.Writes[string(k)])
		}
	}
	return writes
}

func TestOwnerBoundaryCostPartial(t *testing.T) {
	m, _, db := prepared(t, "verified")
	g := m.dst
	db.allowSnapshot = true
	g.moveBoundary = true
	req := decision("a", "next", 3, 2)
	for range 20 {
		phase, err := m.install(1)
		if err != nil {
			t.Fatal(err)
		}
		if phase != "install" {
			t.Fatal("missed partial history")
		}
		if db.data[string(g.key("mark", "a", 1))] != nil {
			break
		}
	}
	if db.data[string(g.key("mark", "a", 1))] == nil || db.data[string(g.key("mark", "a", 3))] != nil {
		t.Fatal("expected partial markers")
	}
	if _, err := g.CommitDecision(t.Context(), req); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	if a := g.commitGroup(0, []*v.CommitDecisionRequest{req})[0]; connect.CodeOf(a.err) != connect.CodeFailedPrecondition {
		t.Fatal(a.err)
	}
	takeBatch(t, g, "partial", 0)
	installTo(t, m, "ready")
	takeBatch(t, g, "partial", 0)
	if err := m.activate(); err != nil {
		t.Fatal(err)
	}
	if err := g.register(g.route("z")); err != nil {
		t.Fatal(err)
	}
	db.unknown = "absent"
	if _, err := g.CommitDecision(t.Context(), decision("z", "lead", 0, 1)); err != nil {
		t.Fatal(err)
	}
	db.unknown = "committed"
	a := g.commitGroup(0, []*v.CommitDecisionRequest{req})[0]
	if a.err != nil || !a.out.GetReplayed() {
		t.Fatal(a)
	}
	if len(db.attempts[len(db.attempts)-1].Writes) != 0 {
		t.Fatal("replay rewrote evidence")
	}
	checkAck(t, g, "partial", takeBatch(t, g, "partial", 1).GetGrantId(), 0)
	takeBatch(t, g, "partial", 2)
}

func TestOwnerBoundaryCostLegacy(t *testing.T) {
	a, _, clock, _ := oppositeMoves(t)
	legacy := takeBatch(t, a, "legacy", 2)
	delete(a.db.(*ownerDB).data, string(a.key("mark", "z", 1)))
	a.moveBoundary = true
	*clock = retryTicket(t, legacy).Expires.Add(skew)
	retry := takeBatch(t, a, "legacy", 2)
	for i, r := range legacy.GetRecords() {
		if !proto.Equal(r, retry.GetRecords()[i]) {
			t.Fatal(i)
		}
	}
	checkAck(t, a, "legacy", legacy.GetGrantId(), connect.CodeAborted)
	checkAck(t, a, "legacy", retry.GetGrantId(), 0)
}

// Neither missing origin nor missing staged head is a positive local proof.
func TestOwnerBoundaryCostOrigin(t *testing.T) {
	old, _, _, _ := oppositeMoves(t)
	next := boundaryGateway(t, old)
	db := old.db.(*ownerDB)
	if _, err := old.historyOrigin(db.begin(), "z"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	tx := db.begin()
	origin, err := next.historyOrigin(tx, "z")
	if err != nil || origin.through != 1 || origin.source == nil || len(tx.Reads) != 2 {
		t.Fatal(origin, err)
	}
	for _, k := range []fdb.Key{next.key("origin", next.route("z").bucket), append(origin.stage, origin.source.familyKey("head", "z")...)} {
		tx = db.begin()
		delete(tx.Data, string(k))
		missing, err := next.historyOrigin(tx, "z")
		if err != nil || missing.through != 0 {
			t.Fatal(missing, err)
		}
		page, err := old.prefix(tx, 0, 0, 2)
		if err != nil {
			t.Fatal(err)
		}
		cut, err := old.movePage(tx, page)
		if err != nil || len(cut) != 1 {
			t.Fatal(cut, err)
		}
	}
}
