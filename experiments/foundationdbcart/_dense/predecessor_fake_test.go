//go:build ownerfake

package main

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func takeBatch(t *testing.T, g *gateway, name string, size int) *v.PullResponse {
	t.Helper()
	p, err := g.Pull(t.Context(), v.PullRequest_builder{Subscriber: name}.Build())
	if err != nil || len(p.GetRecords()) != size || (p.GetGrantId() == "") != (size == 0) {
		t.Fatal(name, p, err)
	}
	return p
}

func checkAck(t *testing.T, g *gateway, name, id string, want connect.Code) {
	t.Helper()
	_, err := g.Ack(t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: id}.Build())
	if (want == 0 && err != nil) || (want != 0 && connect.CodeOf(err) != want) {
		t.Fatal(name, err)
	}
}

func movedBatch(t *testing.T) (move, *v.PullResponse, *time.Time, *time.Time, *projectionFile) {
	t.Helper()
	m, src, dst, _ := copyFixture(t)
	src.allowSnapshot, dst.allowSnapshot = true, true
	a, b := time.Unix(900000, 0), time.Unix(100, 0)
	m.src.now = func() time.Time { return a }
	m.dst.now = func() time.Time { return b }
	app := &projectionFile{path: t.TempDir() + "/projection"}
	if err := app.deliver(t.Context(), m.src, "other", takeBatch(t, m.src, "other", 6)); err != nil {
		t.Fatal(err)
	}
	old := takeBatch(t, m.src, "view", 6)
	if err := m.begin(); err != nil {
		t.Fatal(err)
	}
	advanceTo(t, m, "verified", 2)
	installTo(t, m, "ready")
	if err := m.activate(); err != nil {
		t.Fatal(err)
	}
	takeBatch(t, m.dst, "view", 0)
	if _, err := m.dst.CommitDecision(t.Context(), decision("a", "next", 3, 1)); err != nil {
		t.Fatal(err)
	}
	return m, old, &a, &b, app
}

func TestOwnerOvertake(t *testing.T) {
	m, old, _, _, _ := movedBatch(t)
	var applied []uint64
	// Negative control: apply in arrival order and acknowledge both legal grants.
	for _, batch := range []struct {
		g *gateway
		p *v.PullResponse
	}{{m.dst, takeBatch(t, m.dst, "view", 1)}, {m.src, old}} {
		for _, r := range batch.p.GetRecords() {
			if r.GetStreamId() == "a" {
				applied = append(applied, r.GetVersion())
			}
		}
		checkAck(t, batch.g, "view", batch.p.GetGrantId(), 0)
	}
	if !slices.Equal(applied, []uint64{4, 1, 2, 3}) {
		t.Fatal(applied)
	}
}

type offlineCell struct{}

func (offlineCell) Transact(func(fdb.Transaction) (any, error)) (any, error) {
	return nil, fdb.Error{Code: 1007}
}
func (offlineCell) ReadTransact(func(fdb.ReadTransaction) (any, error)) (any, error) {
	return nil, fdb.Error{Code: 1007}
}

func waitFor(t *testing.T, g *gateway, name, token string, want bool) {
	t.Helper()
	p, err := g.Passed(t.Context(), v.PassedRequest_builder{Subscriber: name, Token: token}.Build())
	if err != nil || p.GetPassed() != want {
		t.Fatal(name, token, p, err)
	}
}

func TestOwnerPredecessor(t *testing.T) {
	m, old, ca, cb, app := movedBatch(t)
	a, b := m.src, m.dst
	replay, err := b.CommitDecision(t.Context(), decision("a", "cmd", 0, 3))
	if err != nil || !replay.GetReplayed() || replay.GetToken() != old.GetRecords()[5].GetPosition() {
		t.Fatal(replay, err)
	}
	oldToken := replay.GetToken()
	peerID := peer(b, b.route("a"), "neighbor")
	out, err := b.CommitDecision(t.Context(), decision(peerID, "first", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	path := app.path
	deliver := func(g *gateway, name string, p *v.PullResponse) {
		t.Helper()
		if err := app.deliver(t.Context(), g, name, p); err != nil {
			t.Fatal(err)
		}
	}
	// The other subscriber retains its pre-move checkpoint.
	waitFor(t, a, "other", oldToken, true)
	waitFor(t, a, "view", oldToken, false)
	saved := a.db
	a.db = offlineCell{}
	if _, err := a.Passed(t.Context(), v.PassedRequest_builder{Subscriber: "view", Token: oldToken}.Build()); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	if _, err := a.Pull(t.Context(), v.PullRequest_builder{Subscriber: "view"}.Build()); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	// A remains offline while a subscriber with predecessors makes progress.
	deliver(b, "other", takeBatch(t, b, "other", 2))
	waitFor(t, b, "other", out.GetToken(), true)
	for range 3 {
		early := takeBatch(t, b, "view", 2)
		if err := app.deliver(t.Context(), b, "view", early); !errors.Is(err, errPredecessor) {
			t.Fatal(err)
		}
		waitFor(t, b, "view", out.GetToken(), false)
		takeBatch(t, b, "view", 0)
		*cb = cb.Add(lease + skew)
	}
	state, err := app.read()
	if err != nil || len(state["view"].Receipts) != 0 || len(state["view"].Effects) != 0 {
		t.Fatal(state, err)
	}
	a.db = saved
	waitFor(t, a, "other", oldToken, true)
	takeBatch(t, a, "view", 0)
	// Commit the effect, then lose the worker before it sends Ack.
	if err := app.apply(a, "view", old); err != nil {
		t.Fatal(err)
	}
	app = &projectionFile{path: path}
	waitFor(t, a, "view", oldToken, false)
	deliver(b, "view", takeBatch(t, b, "view", 2))
	waitFor(t, b, "view", out.GetToken(), true)
	waitFor(t, a, "view", oldToken, false)
	if _, err := b.Passed(t.Context(), v.PassedRequest_builder{Subscriber: "view", Token: oldToken}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	*ca = ca.Add(lease)
	checkAck(t, a, "view", old.GetGrantId(), connect.CodeAborted)
	takeBatch(t, a, "view", 0)
	*ca = ca.Add(skew)
	retry := takeBatch(t, a, "view", 6)
	checkAck(t, a, "view", old.GetGrantId(), connect.CodeAborted)
	checkAck(t, a, "other", retry.GetGrantId(), connect.CodeAborted)
	checkAck(t, b, "view", retry.GetGrantId(), connect.CodeAborted)
	var partial grant
	if err := json.Unmarshal([]byte(retry.GetGrantId()), &partial); err != nil {
		t.Fatal(err)
	}
	partial.End--
	checkAck(t, a, "view", string(encode(partial)), connect.CodeAborted)
	waitFor(t, a, "view", oldToken, false)
	changed := proto.CloneOf(retry)
	changed.GetRecords()[0].GetEvent().SetData([]byte("changed"))
	if err := app.deliver(t.Context(), a, "view", changed); err == nil {
		t.Fatal("conflicting receipt")
	}
	waitFor(t, a, "view", oldToken, false)
	deliver(a, "view", retry)
	waitFor(t, a, "view", oldToken, true)
	state, err = app.read()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"view", "other"} {
		s := state[name]
		if len(s.Receipts) != 8 || !slices.Equal(s.Effects["a"], []string{a.position(0, 4), a.position(0, 5), oldToken, b.position(0, 1)}) || !slices.Equal(s.Effects[peerID], []string{out.GetToken()}) || len(s.Effects["z"]) != 3 {
			t.Fatal(name, s)
		}
	}
}

func TestOwnerRollbackPrefix(t *testing.T) {
	m, old, _, _, _ := movedBatch(t)
	app := &projectionFile{path: t.TempDir() + "/projection"}
	for _, size := range []int{5, 6} {
		bad := proto.CloneOf(old)
		if size == 5 {
			bad.SetRecords(bad.GetRecords()[:5])
		} else {
			bad.GetRecords()[5].SetVersion(7)
		}
		if err := app.deliver(t.Context(), m.src, "view", bad); err == nil {
			t.Fatal("accepted incomplete batch")
		}
		s, err := app.read()
		if err != nil || len(s) != 0 {
			t.Fatal(s, err)
		}
		waitFor(t, m.src, "view", m.src.position(0, 1), false)
	}
}
