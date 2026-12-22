package celltest

import (
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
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
