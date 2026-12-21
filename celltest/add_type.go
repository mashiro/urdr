package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func checkAddType(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	appendEvent := func(typ, id string, version uint64) string {
		t.Helper()
		ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
		out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{
			StreamType: typ, StreamId: "same", ExpectedVersion: version,
			Command: "add", CommandId: id, Events: []*v.DecidedEvent{ev},
		}.Build())
		if err != nil || out.GetVersion() != version+1 {
			t.Fatal(typ, out, err)
		}
		return out.GetToken()
	}
	first := appendEvent("cart", "first", 0)
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(ctx); err != nil {
		t.Fatal(err)
	}
	second := appendEvent("cart", "second", 1)
	order := appendEvent("order", "first", 0)
	pending := map[string]string{first: "cart", second: "cart", order: "order"}
	for typ, tokens := range map[string][]string{"cart": {first, second}, "order": {order}} {
		h, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: typ, StreamId: "same"}.Build())
		if err != nil || len(h.GetRecords()) != len(tokens) {
			t.Fatal(h, err)
		}
		for i, r := range h.GetRecords() {
			if r.GetPosition() != tokens[i] || r.GetStreamType() != typ {
				t.Fatal(r)
			}
		}
	}
	for len(pending) > 0 {
		g, err := c.Pull(ctx, v.PullRequest_builder{Subscriber: "both"}.Build())
		if err != nil || len(g.GetRecords()) == 0 {
			t.Fatal(g, err)
		}
		for _, r := range g.GetRecords() {
			if typ, ok := pending[r.GetPosition()]; !ok || typ != r.GetStreamType() {
				t.Fatal(r)
			}
			delete(pending, r.GetPosition())
		}
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "both", GrantId: g.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	for _, typ := range []string{"", "bad\x00type"} {
		if _, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: typ, StreamId: "same"}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(typ, err)
		}
	}
}
