package foundationdb

import (
	"testing"
	"time"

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
		ranges, err := g.tokens.Verify(out[i].GetToken(), time.Now())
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

func TestOutcomesAfterARestore(t *testing.T) {
	s := newFDBStorage(t, 4)
	open := func() urdr.Cell {
		c, err := s.Open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	restoretest.Check(t, open(), func() urdr.Cell {
		db, err := s.Recover(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		restoretest.Restart(t, db)
		return open()
	})
}
