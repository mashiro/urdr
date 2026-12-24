package foundationdb

import (
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/restoretest"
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

// startEpoch gives the domain a new epoch, as after a restore.
func startEpoch(t *testing.T, g *gateway) {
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

func TestResendAfterARestore(t *testing.T) {
	fdbtest.RequireClusters(t)
	open := func() *gateway {
		g, err := openGateway("/tmp/4500.cluster", "resend-restore", "resend-restore", 4)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	before := open()
	restoretest.Check(t, before.client(), func() urdr.Cell {
		startEpoch(t, before)
		return open().client()
	})
}

// A new epoch stands for a restored domain. A process that was open before
// must stop, and a wait for an older command has no answer there.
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
	startEpoch(t, g)
	if g.Check(ctx) == nil || g.Migrate(ctx) == nil {
		t.Fatal("a process kept the old epoch")
	}
	g = open()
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
