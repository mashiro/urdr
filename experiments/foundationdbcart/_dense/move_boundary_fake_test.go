//go:build ownerfake

package main

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func boundaryGateway(t *testing.T, g *gateway) *gateway {
	t.Helper()
	next, err := bindLayout(g.db, g.domain, g.typ, g.source, g.shards, 8)
	if err != nil {
		t.Fatal(err)
	}
	next.now, next.moveBoundary = g.now, true
	return next
}

func TestOwnerMoveBoundary(t *testing.T) {
	ctx := t.Context()
	a, b, ca, _ := oppositeMoves(t)
	legacy := takeBatch(t, a, "legacy", 2)
	a.moveBoundary, b.moveBoundary = true, true
	app := &projectionFile{path: t.TempDir() + "/projection"}
	deliver := func(g *gateway, name string, p *v.PullResponse) {
		t.Helper()
		if err := app.deliver(ctx, g, name, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, g := range []*gateway{a, b} {
		deliver(g, "view", takeBatch(t, g, "view", 1))
		waitFor(t, g, "view", g.position(0, 1), true)
		waitFor(t, g, "view", g.position(0, 2), false)
		waitFor(t, g, "other", g.position(0, 1), false)
	}
	deliver(b, "view", takeBatch(t, b, "view", 1))
	a = boundaryGateway(t, a)
	if _, err := a.CommitDecision(ctx, decision("z", "pair", 2, 2)); err != nil {
		t.Fatal(err)
	}
	old := takeBatch(t, a, "view", 3)
	x := retryTicket(t, old)
	partial := x
	partial.End--
	checkAck(t, a, "view", string(encode(partial)), connect.CodeAborted)
	if err := app.apply(a, "view", old); err != nil {
		t.Fatal(err)
	}
	app = &projectionFile{path: app.path}
	a = boundaryGateway(t, a)
	out, err := a.CommitDecision(ctx, decision("z", "tail", 4, 1))
	if err != nil {
		t.Fatal(err)
	}
	*ca = x.Expires.Add(-skew)
	checkAck(t, a, "view", old.GetGrantId(), connect.CodeAborted)
	takeBatch(t, a, "view", 0)
	*ca = x.Expires.Add(skew)
	retry := takeBatch(t, a, "view", 3)
	y := retryTicket(t, retry)
	if y.After != x.After || y.End != x.End || y.Generation != x.Generation+1 || y.Nonce == x.Nonce || !y.Expires.Equal(ca.Add(lease)) {
		t.Fatal(x, y)
	}
	for i, r := range old.GetRecords() {
		if !proto.Equal(r, retry.GetRecords()[i]) {
			t.Fatal(i)
		}
	}
	checkAck(t, a, "view", old.GetGrantId(), connect.CodeAborted)
	waitFor(t, a, "view", a.position(0, 4), false)
	deliver(a, "view", retry)
	waitFor(t, a, "view", a.position(0, 4), true)
	waitFor(t, a, "view", out.GetToken(), false)
	deliver(a, "view", takeBatch(t, a, "view", 1))
	waitFor(t, a, "view", out.GetToken(), true)

	// An old unsplit grant stays indivisible, even if the new rule would cut it.
	p := takeBatch(t, a, "legacy", 2)
	if retryTicket(t, p).End != retryTicket(t, legacy).End {
		t.Fatal(p)
	}
	if err := app.deliver(ctx, a, "legacy", p); !errors.Is(err, errPredecessor) {
		t.Fatal(err)
	}
	waitFor(t, a, "legacy", a.position(0, 1), false)
	deliver(a, "other", takeBatch(t, a, "other", 1))
	deliver(b, "other", takeBatch(t, b, "other", 1))
	deliver(b, "other", takeBatch(t, b, "other", 1))
	deliver(a, "other", takeBatch(t, a, "other", 4))
	state, err := app.read()
	if err != nil || len(state) != 2 || len(state["view"].Receipts) != 7 || !reflect.DeepEqual(state["view"], state["other"]) {
		t.Fatal(state, err)
	}
}

func TestOwnerMoveDecisionPage(t *testing.T) {
	a, b, _, _ := oppositeMoves(t)
	a = boundaryGateway(t, a)
	b.moveBoundary = true
	app := &projectionFile{path: t.TempDir() + "/projection"}
	for _, g := range []*gateway{a, b} {
		if err := app.deliver(t.Context(), g, "view", takeBatch(t, g, "view", 1)); err != nil {
			t.Fatal(err)
		}
	}
	out, err := a.CommitDecision(t.Context(), decision("z", "many", 2, pageSize+1))
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{pageSize, 2} {
		if err := app.deliver(t.Context(), a, "view", takeBatch(t, a, "view", n)); err != nil {
			t.Fatal(err)
		}
		waitFor(t, a, "view", out.GetToken(), n == 2)
	}
}

// A stream can leave a cell whose preceding incoming stream is still blocked.
func TestOwnerMoveBoundaryChain(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(100, 0)
	a, nextA := cycleCell(t, "A", "a", &now)
	b, nextB := cycleCell(t, "B", "b", &now)
	c, nextC := cycleCell(t, "C", "c", &now)
	for _, g := range []*gateway{a, b, c} {
		g.moveBoundary = true
	}
	boundaryMove(t, a, nextB, "a", 1, 2)
	boundaryMove(t, b, nextC, "b", 1, 1)
	boundaryMove(t, c, nextA, "c", 1, 1)
	app := &projectionFile{path: t.TempDir() + "/projection"}
	deliver := func(g *gateway, n int) error {
		t.Helper()
		return app.deliver(ctx, g, "view", takeBatch(t, g, "view", n))
	}
	if !errors.Is(deliver(c, 2), errPredecessor) || !errors.Is(deliver(b, 3), errPredecessor) {
		t.Fatal("early successor")
	}
	if err := deliver(a, 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, b, "view", b.position(0, 3), false)
	takeBatch(t, b, "view", 0)
	now = now.Add(lease + skew)
	for _, step := range []struct {
		g *gateway
		n int
	}{{b, 3}, {c, 2}, {a, 1}} {
		if err := deliver(step.g, step.n); err != nil {
			t.Fatal(err)
		}
	}
	state, err := app.read()
	if err != nil || len(state["view"].Receipts) != 7 {
		t.Fatal(state, err)
	}
	waitFor(t, a, "view", a.position(0, 2), true)
	waitFor(t, b, "view", b.position(0, 3), true)
	waitFor(t, c, "view", c.position(0, 2), true)
}

func TestOwnerMoveBoundarySource(t *testing.T) {
	now := time.Unix(100, 0)
	a, nextA := cycleCell(t, "A", "a", &now)
	b, _ := cycleCell(t, "B", "b", &now)
	c, _ := cycleCell(t, "C", "c", &now)
	a.moveBoundary = true
	if _, err := a.CommitDecision(t.Context(), decision("a", "first", 0, 1)); err != nil {
		t.Fatal(err)
	}
	boundaryMove(t, b, nextA, "b", 3, 2)
	// A local continuation inside the second page needs no cut.
	if _, err := a.CommitDecision(t.Context(), decision("a", "again", 1, 1)); err != nil {
		t.Fatal(err)
	}
	boundaryMove(t, c, nextA, "c", 3, 2)
	for _, n := range []int{1, 3, 2} {
		checkAck(t, a, "view", takeBatch(t, a, "view", n).GetGrantId(), 0)
	}
}

func boundaryMove(t *testing.T, src, dst *gateway, id string, before, after int) {
	t.Helper()
	if _, err := src.CommitDecision(t.Context(), decision(id, "old", 0, before)); err != nil {
		t.Fatal(err)
	}
	m := move{src, dst, src.route(id), "move-" + id}
	if err := m.begin(); err != nil {
		t.Fatal(err)
	}
	advanceTo(t, m, "verified", 2)
	installTo(t, m, "ready")
	if err := m.activate(); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.CommitDecision(t.Context(), decision(id, "new", uint64(before), after)); err != nil {
		t.Fatal(err)
	}
}

func boundaryFixture(t *testing.T, incoming, size int) (*gateway, *gateway, *gateway, []*v.CommitDecisionRequest) {
	now := time.Unix(100, 0)
	old, g := cycleCell(t, "A", "reserved", &now)
	src, _ := cycleCell(t, "B", "reserved", &now)
	old.moveBoundary = true
	local := pageSize - incoming
	buckets := map[int]bool{g.route("reserved").bucket: true}
	var reqs []*v.CommitDecisionRequest
	for i := 0; len(reqs) < pageSize; i++ {
		id := fmt.Sprintf("s%03d", i)
		r := g.route(id)
		if buckets[r.bucket] {
			continue
		}
		buckets[r.bucket] = true
		writer := g
		if len(reqs) >= local {
			writer = src
		}
		if err := writer.register(writer.route(id)); err != nil {
			t.Fatal(err)
		}
		req := decision(id, "first", 0, 1)
		req.GetEvents()[0].SetData(make([]byte, size))
		if _, err := writer.CommitDecision(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if writer != g {
			m := move{src, g, src.route(id), "move-" + id}
			if err := m.begin(); err != nil {
				t.Fatal(err)
			}
			advanceTo(t, m, "verified", 32)
			for range 30 {
				phase, err := m.install(32)
				if err != nil {
					t.Fatal(err)
				}
				if phase == "ready" {
					break
				}
			}
			if err := m.activate(); err != nil {
				t.Fatal(err)
			}
		}
		reqs = append(reqs, decision(id, "second", 1, 1))
	}
	// Drain the local first versions, then append the measured suffix in groups.
	checkAck(t, old, "cost", takeBatch(t, old, "cost", local).GetGrantId(), 0)
	for i := 0; i < len(reqs); i += 8 {
		for _, a := range g.commitGroup(0, reqs[i:i+8]) {
			if a.err != nil {
				t.Fatal(a.err)
			}
		}
	}
	return old, g, src, reqs
}
