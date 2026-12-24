package foundationdb

import (
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
)

// The commands of a packet share one stamp, so each outcome has to find its
// own events in it.
func TestPacketTokens(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	g, err := openGateway("/tmp/4500.cluster", "packet-tokens", "packet-tokens", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("c", "before", 0, 1)); err != nil {
		t.Fatal(err)
	}
	packet := []*v.CommitDecisionRequest{decision("a", "k", 0, 2), decision("b", "k", 0, 0), decision("c", "k", 1, 3)}
	out, errs := g.commitPacket(ctx, packet)
	want := [][2]uint64{{1, 2}, {}, {2, 4}}
	for i, r := range packet {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		again, err := g.CommitDecision(ctx, r)
		if err != nil || !again.GetReplayed() || again.GetToken() != out[i].GetToken() {
			t.Fatal(again, err)
		}
		ranges, err := g.tokens.Verify(out[i].GetToken())
		if err != nil {
			t.Fatal(err)
		}
		if want[i][1] == 0 {
			if len(ranges) != 0 {
				t.Fatalf("a command without events names %+v", ranges)
			}
			continue
		}
		h, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: r.GetStreamId(), AfterVersion: want[i][0] - 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		last := h.GetRecords()[len(h.GetRecords())-1]
		if one := (commandtoken.Range{Stream: streamRef(r), First: want[i][0], Last: want[i][1], Position: last.GetPosition()}); len(ranges) != 1 || ranges[0] != one {
			t.Fatalf("token = %+v, want %+v", ranges, one)
		}
	}
}

// A new epoch stands for a restored domain. A process that was open before
// must stop, and a wait for an older command has no answer there.
// restore gives the domain another epoch, as a restore of a backup does.
func (g *gateway) restore(t *testing.T) {
	t.Helper()
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
		fields, err := tuple.Unpack(tx.Get(identityKey(g.domain)).MustGet())
		if err != nil {
			return nil, err
		}
		fields[0] = "restored"
		tx.Set(identityKey(g.domain), fields.Pack())
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestEmissionOfFormerEpoch(t *testing.T) {
	fdbtest.RequireClusters(t)
	open := func() *gateway {
		g, err := openGateway("/tmp/4500.cluster", "epoch-emission", "epoch-emission", 2)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := open()
	celltest.CheckFormerEpoch(t, g.client(), func() urdr.Cell {
		g.restore(t)
		return open().client()
	})
}

func TestEpoch(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	open := func() *gateway {
		g, err := openGateway("/tmp/4500.cluster", "epoch", "epoch", 1)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := open()
	request := decision("a", "k", 0, 1)
	first, err := g.CommitDecision(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	g.restore(t)
	if g.Check(ctx) == nil || g.Migrate(ctx) == nil {
		t.Fatal("a process kept the old epoch")
	}
	old := g
	g = open()
	if _, err := old.CommitDecision(ctx, decision("a", "late", 1, 1)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal("a write of a process with the old epoch:", err)
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	again, err := g.CommitDecision(ctx, request)
	if err != nil || !again.GetReplayed() || again.GetToken() != first.GetToken() {
		t.Fatal(again, err)
	}
	passed := func(token string) error {
		_, err := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "sub", Token: token}.Build())
		return err
	}
	if err := passed(first.GetToken()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("a token of the old epoch:", err)
	}
	next, err := g.CommitDecision(ctx, decision("a", "next", 1, 1))
	if err != nil || passed(next.GetToken()) != nil {
		t.Fatal(next, err)
	}
}
