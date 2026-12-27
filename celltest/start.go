package celltest

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// checkStartFromNow covers what can touch a subscriber before its first
// start. None of it may choose the position in place of that start.
func checkStartFromNow(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// Creating lanes must not hide that the subscriber has not started.
	if g, err := pullGrant(ctx, c, "pulled"); err != nil || g.GetGrantId() != "" {
		t.Fatal(g, err)
	}
	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	first := tokens.End(t, out.GetToken())
	// So must what a failure of its shard leaves in the state.
	j, err := c.ShardOf(first)
	if err != nil {
		t.Fatal(err)
	}
	if err := cellstate.Apply(ctx, c, j, cellstate.Put(cellstate.Failing("failed"), cellstate.Failure{Position: first}, 0)); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pulled", "failed"} {
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromNow: true}.Build()); err != nil {
			t.Fatal(name, err)
		}
		wantPassed(t, c, name, out.GetToken(), outOfRange)
		p, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: first}.Build())
		if err != nil || !p.GetPassed() {
			t.Errorf("%s, started from now, still has the earlier event unread: %v", name, err)
		}
	}
}

// checkStartByPull covers a subscriber whose first grant comes without
// StartSubscriber. That grant starts every shard, not only its own.
func checkStartByPull(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if c.Shards() < 3 {
		t.Fatalf("the Cell has %d shards, want at least 3", c.Shards())
	}
	// Shard 0 stays empty, so the first grant is for another one.
	ids := map[int]string{}
	for i := 0; len(ids) < 2; i++ {
		id := strconv.Itoa(i)
		if j := store.Shard(store.StreamRef{Type: "cart", ID: id}, c.Shards()); (j == 1 || j == 2) && ids[j] == "" {
			ids[j] = id
		}
	}
	for _, id := range ids {
		ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
		if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev}}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	g, err := pullGrant(ctx, c, "direct")
	if err != nil || len(g.GetRecords()) != 1 {
		t.Fatal(g, err)
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "direct", FromNow: true}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("deleting unread stream %s = %v, want FailedPrecondition", id, err)
		}
	}
}
