//go:build ownerfake

package main

import (
	"bytes"
	"fmt"
	"maps"
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func prepared(t *testing.T, phase string) (move, *ownerDB, *ownerDB) {
	t.Helper()
	m, a, b, _ := copyFixture(t)
	if err := m.begin(); err != nil {
		t.Fatal(err)
	}
	advanceTo(t, m, phase, 2)
	return m, a, b
}

func installTo(t *testing.T, m move, phase string) {
	t.Helper()
	for range 50 {
		got, err := m.install(1)
		if err != nil {
			t.Fatal(err)
		}
		if got == phase {
			return
		}
	}
	t.Fatal("stalled", phase)
}

func TestOwnerActivate(t *testing.T) {
	for _, loss := range []string{"", "absent", "committed"} {
		t.Run("loss-"+loss, func(t *testing.T) {
			m, a, b := prepared(t, "verified")
			frozen := maps.Clone(a.data)
			ctx := t.Context()
			for range 50 {
				b.attempts = nil
				b.unknown = loss
				phase, err := m.install(2)
				if err != nil {
					t.Fatal(err)
				}
				for _, tx := range b.attempts {
					if len(tx.Writes) > 3 {
						t.Fatal("oversized")
					}
				}
				a, b = &ownerDB{data: maps.Clone(a.data)}, &ownerDB{data: maps.Clone(b.data)}
				m.src.db, m.dst.db = a, b
				for _, g := range []*gateway{m.src, m.dst} {
					if _, err := g.CommitDecision(ctx, decision("a", "cmd", 0, 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
						t.Fatal(phase, err)
					}
				}
				if phase == "ready" {
					break
				}
			}
			b.unknown = loss
			if err := m.activate(); err != nil {
				t.Fatal(err)
			}
			g := m.dst
			if b.data[string(g.key("counter", 0))] != nil {
				t.Fatal("import allocated positions")
			}
			for k := range b.data {
				if bytes.HasPrefix([]byte(k), g.key("log")) {
					t.Fatal("import enqueued")
				}
			}
			checkImportedOutcomes(t, m)
			out, err := g.CommitDecision(ctx, decision("a", "next", 3, pageSize))
			if err != nil || out.GetVersion() != 3+pageSize || out.GetToken() != g.position(0, pageSize) {
				t.Fatal(out, err)
			}
			live := maps.Clone(b.data)
			if err = m.activate(); err != nil {
				t.Fatal(err)
			}
			if _, err = m.install(2); err == nil {
				t.Fatal("late install")
			}
			refuse(t, m)
			if _, err = m.src.CommitDecision(ctx, decision("a", "late", 3, 1)); err == nil {
				t.Fatal("source writable")
			}
			if !maps.EqualFunc(live, b.data, bytes.Equal) || !maps.EqualFunc(frozen, a.data, bytes.Equal) {
				t.Fatal("late mutation")
			}
			checkImportedHistory(t, m, b)
		})
	}
}

func checkImportedOutcomes(t *testing.T, m move) {
	t.Helper()
	g, ctx := m.dst, t.Context()
	for _, prefix := range []string{"a", "empty", "reject"} {
		id := prefix
		want := v.CommitDecisionResponse_builder{Replayed: true}.Build()
		if prefix == "a" {
			want.SetVersion(3)
			want.SetToken(m.src.position(0, 6))
		} else {
			id = peer(m.src, m.route, prefix)
		}
		if prefix == "reject" {
			want.SetRejection([]byte("no"))
		}
		req := decision(id, "cmd", 99, 1)
		out, err := g.CommitDecision(ctx, req)
		if err != nil || !proto.Equal(out, want) {
			t.Fatal(out, err)
		}
		found, err := g.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamId: id, CommandId: "cmd", Command: "add", Payload: []byte("cmd")}.Build())
		if err != nil || !proto.Equal(found.GetOutcome(), want) {
			t.Fatal(found, err)
		}
		req.SetCommand("another")
		if _, err = g.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
		req.SetCommand("add")
		req.SetPayload([]byte("changed"))
		if _, err = g.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
	}
}

func checkImportedHistory(t *testing.T, m move, b *ownerDB) {
	t.Helper()
	g, ctx := m.dst, t.Context()
	for _, after := range []uint64{0, pageSize} {
		h, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "a", AfterVersion: after, ThroughVersion: 3 + pageSize}.Build())
		if err != nil || len(h.GetRecords()) != min(pageSize, 3+pageSize-int(after)) {
			t.Fatal(h, err)
		}
		for i, r := range h.GetRecords() {
			n := after + uint64(i) + 1
			want := m.src.position(0, n+3)
			if n > 3 {
				want = g.position(0, n-3)
				if !bytes.Equal(b.data[string(g.key("log", 0, n-3))], b.data[string(g.key("history", "a", n))]) {
					t.Fatal("log", n)
				}
			}
			if r.GetVersion() != n || r.GetPosition() != want {
				t.Fatal(r)
			}
		}
	}
	for n, pos := range map[int]string{1: g.position(0, 4), 2: m.src.position(0, 4), 3: (&gateway{source: "foreign"}).position(0, 6), 4: m.src.position(0, 7)} {
		key := string(g.key("history", "a", n))
		raw := b.data[key]
		rec := new(v.ClusterRecord)
		if err := proto.Unmarshal(raw, rec); err != nil {
			t.Fatal(err)
		}
		rec.SetPosition(pos)
		changed, err := proto.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		b.data[key] = changed
		if _, err = g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "a"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatal(n, err)
		}
		b.data[key] = raw
	}
}

func TestOwnerActivationFences(t *testing.T) {
	for _, phase := range []string{"copy", "verify", "verified", "install", "audit", "ready"} {
		t.Run(phase, func(t *testing.T) {
			start := phase
			if phase == "install" || phase == "audit" || phase == "ready" {
				start = "verified"
			}
			m, _, b := prepared(t, start)
			if start != phase {
				installTo(t, m, phase)
			}
			before := maps.Clone(b.data)
			if phase != "ready" && m.activate() == nil {
				t.Fatal("premature activation")
			}
			if phase == "copy" || phase == "verify" {
				if _, err := m.install(2); err == nil {
					t.Fatal("unverified")
				}
			}
			for _, n := range []int{0, 33} {
				if _, err := m.install(n); err == nil {
					t.Fatal(n)
				}
			}
			other, _ := fixture()
			other.db = b
			other.source = "C"
			other.generation = m.dst.generation
			stale, _ := fixture()
			stale.db = b
			stale.source = m.dst.source
			for _, rival := range []move{{m.src, m.dst, m.route, "other"}, {m.src, other, m.route, m.id}, {m.src, stale, m.route, m.id}} {
				if _, err := rival.install(2); err == nil || rival.activate() == nil {
					t.Fatal("wrong binding")
				}
			}
			if !maps.EqualFunc(before, b.data, bytes.Equal) {
				t.Fatal("changed progress")
			}
		})
	}
}

func TestOwnerActivationDamage(t *testing.T) {
	for _, fault := range []string{"stage", "collision", "missing", "changed", "extra", "stage-after-install", "stale-guard", "missing-cut", "marker"} {
		t.Run(fault, func(t *testing.T) {
			m, a, b := prepared(t, "verified")
			g := m.dst
			key := string(g.key("history", "a", 2))
			stage := string(m.prefix()) + string(m.src.key("history", "a", 2))
			switch fault {
			case "stage":
				delete(b.data, stage)
			case "collision":
				b.data[key] = b.data[stage]
			case "missing", "changed", "extra", "stage-after-install":
				installTo(t, m, "audit")
				switch fault {
				case "missing":
					delete(b.data, key)
				case "changed":
					b.data[key] = []byte("bad")
				case "extra":
					b.data[string(g.key("outcome", "a", "extra"))] = []byte("extra")
				case "stage-after-install":
					delete(b.data, stage)
				}
			default:
				installTo(t, m, "ready")
				switch fault {
				case "missing-cut":
					delete(a.data, string(m.src.key("cut", m.route.bucket)))
				case "marker":
					b.data[string(g.key("import", m.route.bucket))] = []byte("bad")
				case "stale-guard":
					r := m.target()
					r.generation--
					b.data[string(g.guardKey(r))] = r.encode(false)
				}
			}
			for range 30 {
				phase, err := m.install(2)
				if err != nil {
					break
				}
				if phase == "ready" {
					t.Fatal("damaged import ready")
				}
			}
			if m.activate() == nil {
				t.Fatal("activated")
			}
			if _, err := g.CommitDecision(t.Context(), decision("a", "fresh", 3, 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal(err)
			}
		})
	}
}

func TestOwnerActivationRace(t *testing.T) {
	m, _, b := prepared(t, "verified")
	b.before = func() {
		installTo(t, m, "ready")
		if err := m.activate(); err != nil {
			t.Fatal(err)
		}
		if _, err := m.dst.CommitDecision(t.Context(), decision("a", "new", 3, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.install(1); err == nil {
		t.Fatal("stale page")
	}
	if err := m.activate(); err != nil {
		t.Fatal(err)
	}
	out, err := m.dst.CommitDecision(t.Context(), decision("a", "new", 3, 1))
	if err != nil || !out.GetReplayed() || out.GetVersion() != 4 || out.GetToken() != m.dst.position(0, 1) {
		t.Fatal(out, err)
	}
	next, _ := fixture()
	next.source = "C"
	next.generation = m.dst.generation + 1
	second := move{m.dst, next, m.target(), "another"}
	if second.begin() == nil {
		t.Fatal("second hop")
	}
}

func TestOwnerActivationLostReply(t *testing.T) {
	for _, loss := range []string{"absent", "committed"} {
		t.Run(loss, func(t *testing.T) {
			m, _, b := prepared(t, "verified")
			installTo(t, m, "ready")
			b.unknown = loss
			called := false
			b.afterLoss = func() {
				called = true
				out, err := m.dst.CommitDecision(t.Context(), decision("a", "in-flight", 3, 1))
				if loss == "absent" {
					if connect.CodeOf(err) != connect.CodeFailedPrecondition {
						t.Fatal(err)
					}
				} else if err != nil || out.GetToken() != m.dst.position(0, 1) {
					t.Fatal(out, err)
				}
			}
			if err := m.activate(); err != nil || !called {
				t.Fatal(err, called)
			}
			out, err := m.dst.CommitDecision(t.Context(), decision("a", "in-flight", 3, 1))
			if err != nil || out.GetReplayed() != (loss == "committed") || out.GetToken() != m.dst.position(0, 1) {
				t.Fatal(out, err)
			}
			if err := m.dst.freeze(m.target()); err != nil {
				t.Fatal(err)
			}
			if m.activate() == nil {
				t.Fatal("revived retired generation")
			}
		})
	}
}

func TestOwnerActivateExistingLog(t *testing.T) {
	m, _, _, _ := copyFixture(t)
	g, ctx := m.dst, t.Context()
	g.shards = 64
	j := g.shard("a")
	if j == 0 {
		t.Fatal("need distinct old and new shards")
	}
	var other string
	for i := 0; ; i++ {
		other = fmt.Sprint("other", i)
		if g.shard(other) == j && g.route(other) != m.target() {
			break
		}
	}
	if err := g.register(g.route(other)); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision(other, "first", 0, 2)); err != nil {
		t.Fatal(err)
	}
	if err := m.begin(); err != nil {
		t.Fatal(err)
	}
	advanceTo(t, m, "verified", 32)
	installTo(t, m, "ready")
	if err := m.activate(); err != nil {
		t.Fatal(err)
	}
	out, err := g.CommitDecision(ctx, decision("a", "next", 3, 1))
	if err != nil || out.GetToken() != g.position(j, 3) {
		t.Fatal(out, err)
	}
	h, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "a", AfterVersion: 2}.Build())
	if err != nil || len(h.GetRecords()) != 2 || h.GetRecords()[0].GetPosition() != m.src.position(0, 6) || h.GetRecords()[1].GetPosition() != out.GetToken() {
		t.Fatal(h, err)
	}
}
