// Package celltest exercises the storage contract shared by Cell implementations.
package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Run checks a fresh cell serving the cart stream type.
func Run(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if c.Shards() < 1 {
		t.Fatal("no shards")
	}
	types := c.StreamTypes()
	if len(types) != 1 || types[0] != "cart" {
		t.Fatal(types)
	}
	types[0] = "other"
	if c.StreamTypes()[0] != "cart" {
		t.Fatal("mutable stream types")
	}
	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	req := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev, ev}}.Build()
	out, err := c.CommitDecision(ctx, req)
	if err != nil || out.GetVersion() != 2 || out.GetToken() == "" {
		t.Fatal(out, err)
	}
	again, err := c.CommitDecision(ctx, req)
	if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
		t.Fatal(again, err)
	}
	lookup, err := c.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k"}.Build())
	if err != nil || lookup.GetOutcome().GetToken() != out.GetToken() {
		t.Fatal(lookup, err)
	}
	req.SetPayload([]byte{1})
	if _, err = c.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("conflicting payload", err)
	}
	req.SetCommandId("another")
	if _, err = c.CommitDecision(ctx, req); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("stale head", err)
	}
	h, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a"}.Build())
	if err != nil || len(h.GetRecords()) != 2 || h.GetThroughVersion() != 2 {
		t.Fatal(h, err)
	}
	missing := v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a", ThroughVersion: 3, AfterVersion: 3}.Build()
	if _, err := c.ReadHistory(ctx, missing); connect.CodeOf(err) != connect.CodeOutOfRange {
		t.Fatal("version beyond head", err)
	}
	p, q := h.GetRecords()[0].GetPosition(), h.GetRecords()[1].GetPosition()
	if q != out.GetToken() {
		t.Fatal("token is not the last position")
	}
	checkPositions(t, c, p, q)
	page, err := c.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "a", Limit: 1}.Build())
	if err != nil || !page.GetMore() || len(page.GetRecords()) != 1 || page.GetRecords()[0].GetPosition() != p {
		t.Fatal(page, err)
	}
	checkDelivery(t, c, q)
	cuts, err := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{StreamType: "cart"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	var positions []string
	for _, cut := range cuts.GetCuts() {
		if cut.GetEndPosition() == "" {
			continue
		}
		r, err := c.ReadReplay(ctx, v.ReadReplayRequest_builder{StreamType: "cart", Source: cut.GetSource(), Shard: cut.GetShard(), EndPosition: cut.GetEndPosition(), Limit: 10}.Build())
		if err != nil || !r.GetDone() {
			t.Fatal(r, err)
		}
		for _, rec := range r.GetRecords() {
			positions = append(positions, rec.GetPosition())
		}
	}
	if len(positions) != 2 || positions[0] != p || positions[1] != q {
		t.Fatal(positions)
	}
}

func checkPositions(t *testing.T, c urdr.Cell, p, q string) {
	t.Helper()
	j, err := c.ShardOf(p)
	if err != nil || j < 0 || j >= c.Shards() {
		t.Fatal(j, err)
	}
	if k, err := c.ShardOf(q); err != nil || j != k {
		t.Fatal(k, err)
	}
	for _, tc := range []struct {
		a, b string
		want int
	}{{p, q, -1}, {q, p, 1}, {q, q, 0}} {
		if got, ok := c.ComparePositions(tc.a, tc.b); !ok || got != tc.want {
			t.Fatal(got, ok)
		}
	}
	src, local, err := store.PositionSource(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "bad", store.ScopePosition(src+"x", local), store.ScopePosition(src, "bad")} {
		if _, err := c.ShardOf(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(bad, err)
		}
		if _, ok := c.ComparePositions(p, bad); ok {
			t.Fatal(bad)
		}
	}
}

func checkDelivery(t *testing.T, c urdr.Cell, token string) {
	t.Helper()
	ctx := t.Context()
	const sub = "audit"
	check := func(passed bool, behind uint64) {
		t.Helper()
		got, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: sub, Token: token}.Build())
		if err != nil || got.GetPassed() != passed {
			t.Fatal(got, err)
		}
		ps, err := c.SubscriberProgress(ctx, []string{sub})
		if err != nil || len(ps) != 1 || ps[0].Name != sub || ps[0].Source == "" || ps[0].TotalEvents != 2 || ps[0].Behind != behind {
			t.Fatal(ps, err)
		}
	}
	check(false, 2)
	grant, err := c.Pull(ctx, v.PullRequest_builder{Subscriber: sub}.Build())
	if err != nil || len(grant.GetRecords()) != 2 || grant.GetGrantId() == "" {
		t.Fatal(grant, err)
	}
	renewed, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: sub, GrantId: grant.GetGrantId()}.Build())
	if err != nil || renewed.GetGrantId() == "" {
		t.Fatal(renewed, err)
	}
	if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: renewed.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	check(true, 0)
}
