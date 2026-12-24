package celltest

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// checkStartFrom covers a subscriber that takes over where another one is.
func checkStartFrom(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	start := func(name, from string) error {
		_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromSubscriber: proto.String(from)}.Build())
		return err
	}
	code := func(what string, err error, want connect.Code) {
		t.Helper()
		if connect.CodeOf(err) != want {
			t.Fatalf("%s = %v, want %v", what, err, want)
		}
	}
	pull := func(name string) *v.PullResponse {
		t.Helper()
		g, err := pullGrant(ctx, c, name)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	pause := func(name string, paused bool) {
		t.Helper()
		if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: paused}.Build()); err != nil {
			t.Fatal(err)
		}
	}

	code("starting from itself", start("a", "a"), connect.CodeInvalidArgument)
	code("starting from no name", start("a", ""), connect.CodeInvalidArgument)
	// Nothing can be missed or repeated on an empty log.
	if err := start("empty", "nobody"); err != nil {
		t.Fatal(err)
	}

	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev, ev, ev}}.Build()); err != nil {
		t.Fatal(err)
	}
	code("an unknown source", start("typo", "nobody"), connect.CodeFailedPrecondition)
	pause("undecided", true)
	code("a source that has not started", start("typo", "undecided"), connect.CodeFailedPrecondition)
	// The failure left the choice open.
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "source"}.Build()); err != nil {
		t.Fatal(err)
	}
	held := pull("source")
	if len(held.GetRecords()) != 3 {
		t.Fatal(held)
	}
	first, second := held.GetRecords()[0].GetPosition(), held.GetRecords()[1].GetPosition()
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "source", GrantId: held.GetGrantId(), ThroughPosition: first}.Build()); err != nil {
		t.Fatal(err)
	}
	// What the source holds and has not acknowledged goes to both.
	held = pull("source")
	pause("split", true)
	for _, name := range []string{"split", "typo"} {
		if err := start(name, "source"); err != nil {
			t.Fatal(name, err)
		}
	}
	if g := pull("split"); g.GetGrantId() != "" {
		t.Fatal("grant while paused", g)
	}
	pause("split", false)
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "source", GrantId: held.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	// Starting again moves nothing, whatever the source did since.
	if err := start("split", "source"); err != nil {
		t.Fatal(err)
	}
	if err := start("split", "nobody"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"split", "typo"} {
		if g := pull(name); len(g.GetRecords()) != 2 || g.GetRecords()[0].GetPosition() != second {
			t.Fatalf("%s pulled %v, want the two events after %s", name, g, first)
		}
	}
	if err := start("ahead", "source"); err != nil {
		t.Fatal(err)
	}
	if g := pull("ahead"); g.GetGrantId() != "" {
		t.Fatal("a subscriber started from one that is caught up pulled", g)
	}
}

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
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromNow: proto.Bool(true)}.Build()); err != nil {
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
		if j := int(store.Shard(store.StreamRef{Type: "cart", ID: id}, c.Shards())); (j == 1 || j == 2) && ids[j] == "" {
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
	if _, err := c.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: "direct", HandlerVersion: 1}.Build()); err != nil {
		t.Error(err)
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "direct", FromNow: proto.Bool(true)}.Build()); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("deleting unread stream %s = %v, want FailedPrecondition", id, err)
		}
	}
}
