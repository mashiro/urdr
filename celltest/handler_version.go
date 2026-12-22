package celltest

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// checkHandlerVersion covers the handover between two releases of the same
// subscriber: the older one must neither pass nor skip an event once the
// newer one has started.
func checkHandlerVersion(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	ev := v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()
	out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "a", Command: "add", CommandId: "k", Events: []*v.DecidedEvent{ev, ev, ev}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	last := out.GetToken()
	shard, err := c.ShardOf(last)
	if err != nil {
		t.Fatal(err)
	}

	const sub = "mail"
	start := func(name string, version, want uint64) {
		t.Helper()
		res, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, HandlerVersion: version}.Build())
		if err != nil || res.GetHandlerVersion() != want {
			t.Fatalf("start at %d = %v, %v; want version %d", version, res, err, want)
		}
	}
	pull := func(name string, version uint64) *v.PullDeliveryResponse {
		t.Helper()
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, HandlerVersion: version}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	superseded := func(name string, version uint64) {
		t.Helper()
		if d := pull(name, version); !d.GetSuperseded() || d.GetGrant().GetGrantId() != "" || len(d.GetGrant().GetRecords()) != 0 {
			t.Fatalf("version %d pulled %v, want superseded", version, d)
		}
	}
	// granted waits for the lease a revoked grant leaves behind.
	granted := func(name string, version uint64, records int) *v.PullResponse {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			d := pull(name, version)
			if d.GetSuperseded() {
				t.Fatalf("version %d is superseded", version)
			}
			if g := d.GetGrant(); g.GetGrantId() != "" {
				if len(g.GetRecords()) != records {
					t.Fatalf("records = %v, want %d", g.GetRecords(), records)
				}
				return g
			}
			if time.Now().After(deadline) {
				t.Fatalf("no grant for version %d", version)
			}
		}
	}
	ack := func(name string, g *v.PullResponse, through string) error {
		_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: g.GetGrantId(), ThroughPosition: through}.Build())
		return err
	}
	state := func(name string) *v.GetStateResponse {
		t.Helper()
		res, err := c.GetState(ctx, v.GetStateRequest_builder{Subscriber: name}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	skip := func(version uint64, pos string) error {
		_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{
			Shard: int32(shard), Subscriber: sub, HandlerVersion: proto.Uint64(version),
			Changes: []*v.StateChange{cellstate.Put(cellstate.SkipKey(sub, pos), cellstate.Skipped{Position: pos}, 0)},
		}.Build())
		return err
	}
	pause := func(name string, paused bool) {
		t.Helper()
		if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: paused}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	set := func(name string, version uint64) error {
		_, err := c.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: name, HandlerVersion: version, Actor: "ops"}.Build())
		return err
	}
	code := func(what string, err error, want connect.Code) {
		t.Helper()
		if connect.CodeOf(err) != want {
			t.Fatalf("%s = %v, want %v", what, err, want)
		}
	}

	start(sub, 1, 1)
	superseded(sub, 0)
	superseded(sub, 2)
	first := granted(sub, 1, 3)
	head := first.GetRecords()[0].GetPosition()
	if err := ack(sub, first, head); err != nil {
		t.Fatal(err)
	}
	held := granted(sub, 1, 2)
	before := state(sub).GetGeneration()

	// The new release starts while the old one holds a grant.
	start(sub, 2, 2)
	superseded(sub, 1)
	_, err = c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: sub, GrantId: held.GetGrantId()}.Build())
	code("renewing a revoked grant", err, connect.CodeAborted)
	code("acknowledging a revoked grant", ack(sub, held, ""), connect.CodeAborted)
	code("acknowledging part of a revoked grant", ack(sub, held, held.GetRecords()[0].GetPosition()), connect.CodeAborted)
	code("an old skip", skip(1, last), connect.CodeFailedPrecondition)
	_, err = c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(shard), Subscriber: sub, Generation: proto.Uint64(before), Changes: []*v.StateChange{cellstate.Put(cellstate.Failing(sub), cellstate.Failure{}, 0)}}.Build())
	code("an old failure", err, connect.CodeAborted)
	for pos, want := range map[string]bool{head: true, last: false} {
		if res, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: sub, Token: pos}.Build()); err != nil || res.GetPassed() != want {
			t.Fatal(pos, res, err)
		}
	}

	// A restart of the old release does not take the subscriber back, and
	// one of the new release revokes nothing.
	start(sub, 1, 2)
	start(sub, 0, 2)
	again := granted(sub, 2, 2)
	start(sub, 2, 2)
	if err := ack(sub, again, again.GetRecords()[0].GetPosition()); err != nil {
		t.Fatal(err)
	}

	// A pause outlives a new version, and does not refuse its skips.
	pause(sub, true)
	start(sub, 3, 3)
	if st := state(sub); !st.GetPaused() || st.GetHandlerVersion() != 3 {
		t.Fatal(st)
	}
	if d := pull(sub, 3); d.GetSuperseded() || d.GetGrant().GetGrantId() != "" {
		t.Fatal("grant while paused", d)
	}
	if err := skip(3, last); err != nil {
		t.Fatal(err)
	}
	pause(sub, false)
	if st := state(sub); st.GetPaused() || st.GetHandlerVersion() != 3 {
		t.Fatal(st)
	}

	// Only an operator returns the subscriber to an older version.
	code("the current version", set(sub, 3), connect.CodeFailedPrecondition)
	code("an unknown subscriber", set("nobody", 1), connect.CodeFailedPrecondition)
	if err := cellstate.Apply(ctx, c, shard, cellstate.Put(cellstate.SkipKey("marked", last), cellstate.Skipped{Position: last}, 0)); err != nil {
		t.Fatal(err)
	}
	code("a subscriber with only a skip", set("marked", 1), connect.CodeFailedPrecondition)
	if err := set(sub, 1); err != nil {
		t.Fatal(err)
	}
	superseded(sub, 3)
	if ps, err := c.SubscriberProgress(ctx, []string{sub}); err != nil || len(ps) != 1 || ps[0].HandlerVersion != 1 {
		t.Fatal(ps, err)
	}
	if err := ack(sub, granted(sub, 1, 1), ""); err != nil {
		t.Fatal(err)
	}

	// A pause before the first start leaves the version open too.
	pause("early", true)
	code("a subscriber that has not started", set("early", 1), connect.CodeFailedPrecondition)
	start("early", 2, 2)
	if st := state("early"); !st.GetPaused() || st.GetHandlerVersion() != 2 {
		t.Fatal(st)
	}
	pause("early", false)
	superseded("early", 0)
	granted("early", 2, 3)
}
