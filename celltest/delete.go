package celltest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/internal/testutil/permit"
	"github.com/mashiro/urdr/internal/testutil/tokens"
)

func cellDelete(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	app := urdr.New(c)
	defer func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	}()
	cart := load.NewCartStream[loadcart.State](app)
	cart.SnapshotEvery(1, "v1")
	cart.SnapshotWith(loadcart.Encode, loadcart.Decode)
	owner := urdr.NewUnique(app, "sku")
	urdr.ClaimUnique(owner, cart, func(e urdr.Envelope[*load.CartEvent], tx *urdr.UniqueTx) { tx.Claim(e.Event.GetItemAdded().GetSku()) })
	add := load.NewLoadServiceAddItemCommand(cart, loadcart.State.Add)
	r := urdr.NewReactor(app, "required")
	urdr.Observe(r, cart, func(context.Context, urdr.Delivery[*load.CartEvent]) error { return nil })
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "retired"}.Build()); err != nil {
		t.Fatal(err)
	}
	put := func(id, key, sku string) (string, error) {
		result, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: id, CommandId: key, Sku: sku, Quantity: 1}.Build())
		if err != nil {
			return "", err
		}
		return tokens.End(t, result.Token), nil
	}
	first, err := put("gone", "one", "tea")
	if err != nil {
		t.Fatal(err)
	}
	if err := cart.Delete(ctx, "gone", urdr.WithIgnoredSubscribers("retired")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("delete before ack: %v", err)
	}
	grant, err := pullGrant(ctx, c, "required")
	if err != nil || len(grant.GetRecords()) != 1 {
		t.Fatal(grant, err)
	}
	if err := cart.Delete(ctx, "gone", urdr.WithIgnoredSubscribers("retired")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "required", GrantId: grant.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := cart.Delete(ctx, "gone"); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "retired") {
		t.Fatalf("delete with another subscriber behind = %v, want FailedPrecondition naming retired", err)
	}
	j, err := c.ShardOf(first)
	if err != nil {
		t.Fatal(err)
	}
	step := cellstate.StepPrefix("retired", first) + "receipt"
	if err := cellstate.Apply(ctx, c, j, v.StateChange_builder{Key: step, Value: make([]byte, 72000)}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := cart.Delete(ctx, "gone", urdr.WithIgnoredSubscribers("retired")); err != nil {
		t.Fatal(err)
	}
	if err := cart.Delete(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	if res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Keys: []string{step}}.Build()); err != nil || res.GetEntries()[0].GetVersion() != 0 {
		t.Fatal("orphaned step", err)
	}
	if _, ok, err := owner.Lookup(ctx, "tea"); ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: first}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatal(err)
	}
	if p, err := cart.History(ctx, "gone", 0, 0); err != nil || len(p.Events) != 0 {
		t.Fatal(p, err)
	}
	if _, version, err := cart.State(ctx, "gone"); err != nil || version != 0 {
		t.Fatal(version, err)
	}
	denied := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "gone", Command: "decline", CommandId: "denied", Rejection: []byte("denied")}.Build()
	permit.Follow(t, c, denied)
	if _, err := c.CommitDecision(ctx, denied); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("rejection on deleted ID: %v", err)
	}
	data, err := proto.Marshal(load.ItemAdded_builder{Sku: "tea"}.CartEvent())
	if err != nil {
		t.Fatal(err)
	}
	pair := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
		v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "other", Command: "pair", CommandId: "pair1", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "item_added", Data: data}.Build()}}.Build(),
		v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "gone", Command: "pair", CommandId: "pair1"}.Build(),
	}}.Build()
	permit.Follow(t, c, pair.GetDecisions()...)
	if _, err := c.CommitAtomic(ctx, pair); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("deleted second stream", err)
	}
	if _, err := put("gone", "two", "cake"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	if err := cart.Delete(ctx, "never"); err != nil {
		t.Fatal(err)
	}
	if _, err := put("never", "three", "cake"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	if _, err := put("alive", "four", "tea"); err != nil {
		t.Fatal(err)
	}
	if err := cart.Delete(ctx, "alive", urdr.WithIgnoredSubscribers("required")); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "retired") {
		t.Fatalf("exclusion leaked to another stream: %v", err)
	}
	latest, err := c.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 10}.Build())
	if err != nil || len(latest.GetRecords()) != 1 || latest.GetRecords()[0].GetStreamId() != "alive" {
		t.Fatal(latest, err)
	}
	for _, cut := range latest.GetCuts() {
		p, err := c.ReadReplay(ctx, v.ReadReplayRequest_builder{Source: cut.GetSource(), Shard: cut.GetShard(), EndPosition: cut.GetEndPosition()}.Build())
		if err != nil || !p.GetDone() {
			t.Fatal(p, err)
		}
		for _, rec := range p.GetRecords() {
			if rec.GetStreamId() != "alive" {
				t.Fatal(rec)
			}
		}
	}
	seen := 0
	for range 3 {
		p, err := pullGrant(ctx, c, "retired")
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range p.GetRecords() {
			if rec.GetStreamId() != "alive" {
				t.Fatal(rec)
			}
			seen++
		}
		if p.GetGrantId() != "" {
			if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "retired", GrantId: p.GetGrantId()}.Build()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if seen != 1 {
		t.Fatal(seen)
	}
	if p, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "retired", Position: first}.Build()); err != nil || !p.GetPassed() {
		t.Fatal(p, err)
	}
}

func cellDeleteSubscribers(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{
		StreamType: "cart", StreamId: "one", Command: "add", CommandId: "one",
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()},
	}.Build()); err != nil {
		t.Fatal(err)
	}
	remove := func(ignored ...string) error {
		_, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{
			StreamType: "cart", StreamId: "one", Reactors: []string{"unstarted"}, IgnoredSubscribers: ignored,
		}.Build())
		return err
	}
	if err := remove(""); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("empty exclusion: %v", err)
	}
	if err := remove(); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "unstarted") {
		t.Fatalf("unstarted reactor: %v", err)
	}
	// A pause before first start records no position. Only the caller's
	// reactor counts until a subscriber starts, even after a resume.
	for _, name := range []string{"unstarted", "other", "resumed", "billing", "from-now"} {
		if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "resumed"}.Build()); err != nil {
		t.Fatal(err)
	}
	want := connect.NewError(connect.CodeFailedPrecondition,
		`subscriber "unstarted" has unread events. Wait for it to catch up or allow it to miss them with WithIgnoredSubscribers (ignored_subscribers)`)
	if err := remove(); connect.CodeOf(err) != want.Code() || err.Error() != want.Error() {
		t.Fatalf("delete before first start = %v, want %v", err, want)
	}
	for _, name := range []string{"paused", "from-now"} {
		now := name == "from-now"
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, FromNow: &now}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "paused", Paused: true}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := remove("unstarted"); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "paused") {
		t.Fatalf("paused subscriber: %v", err)
	}
	additional := []string{"warehouse", "billing", "archive", "mail", "index", "catalog"}
	for _, name := range additional {
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	checkUnread := func(names string, ignored ...string) {
		t.Helper()
		want := connect.NewError(connect.CodeFailedPrecondition, "subscribers "+names+
			" have unread events. Wait for them to catch up or allow them to miss events with WithIgnoredSubscribers (ignored_subscribers)")
		if err := remove(ignored...); connect.CodeOf(err) != want.Code() || err.Error() != want.Error() {
			t.Fatalf("delete ignoring %q = %v, want %v", ignored, err, want)
		}
	}
	checkUnread(`"billing", "catalog", "index", "mail", "paused" and 2 more`, "archive")
	checkUnread(`"catalog", "index", "paused", "unstarted", "warehouse"`, "archive", "billing", "mail")
	checkUnread(`"paused", "unstarted"`, additional...)
	if err := remove(append(additional, "unstarted", "paused")...); err != nil {
		t.Fatal(err)
	}
}

// cellDeleteRace leaves the new event unacknowledged. It must either beat
// deletion and prevent it or lose to the permanent marker.
func cellDeleteRace(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "live"}.Build()); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	write, remove := make(chan error, 1), make(chan error, 1)
	go func() {
		<-ready
		_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "race", Command: "add", CommandId: "one", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build())
		write <- err
	}()
	go func() {
		<-ready
		_, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "race"}.Build())
		remove <- err
	}()
	close(ready)
	w, d := <-write, <-remove
	out, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "race"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if w == nil && connect.CodeOf(d) == connect.CodeFailedPrecondition && out.GetThroughVersion() == 1 {
		return
	}
	if d == nil && connect.CodeOf(w) == connect.CodeFailedPrecondition && out.GetThroughVersion() == 0 {
		return
	}
	t.Fatalf("write = %v, delete = %v, history = %v", w, d, out)
}

// cellDeleteSteps records steps of an event without a pause, also after the
// deletion of its stream, as workers do that have not noticed it. They must not
// hold back the deletion. None of the steps may be left, because nothing cleans
// up for a handler that fails or a process that stops.
func cellDeleteSteps(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		id := fmt.Sprint("gone", i)
		out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: id, Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "item"}.Build()}}.Build())
		if err != nil {
			t.Fatal(err)
		}
		position := tokens.End(t, out.GetToken())
		j, err := c.ShardOf(position)
		if err != nil {
			t.Fatal(err)
		}
		var deleted atomic.Bool
		var workers sync.WaitGroup
		for w := range 4 {
			workers.Go(func() {
				for n, last := 0, false; !last; n++ {
					last = deleted.Load()
					key := cellstate.StepPrefix("mail", position) + fmt.Sprint(w, "-", n)
					if err := cellstate.Apply(ctx, c, j, cellstate.Put(key, "sent", 0)); err != nil {
						t.Error("step:", err)
						return
					}
				}
			})
		}
		_, err = c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id}.Build())
		deleted.Store(true)
		workers.Wait()
		if err != nil {
			t.Fatal(err)
		}
		left, err := cellstate.Scan(ctx, c, j, cellstate.StepPrefix("mail", position), "", 100)
		if err != nil || len(left) != 0 {
			t.Fatalf("%d steps of a deleted event are left, %v", len(left), err)
		}
	}
}

// checkDeleteBusy deletes parked streams while each subscriber keeps retrying
// them and records steps of another stream, commands write to their shard and
// an operator skips a failure there. The other streams of the shard lose
// nothing.
func checkDeleteBusy(t *testing.T, c urdr.Cell) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	p := newParker(t, c, "busy", 6)
	names := []string{"busy", "busy-index"}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: names[1], FromNow: new(true)}.Build()); err != nil {
		t.Fatal(err)
	}
	live, kept, gone := p.streams[0], p.streams[1], p.streams[2:]
	for _, id := range p.streams[1:] {
		p.add(id, 1)
	}

	var mended atomic.Bool
	handled := make([][]uint64, len(names)) // The versions of live.
	working, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer stop()
	for i, name := range names {
		workers.Go(func() {
			for working.Err() == nil {
				d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, MaxParked: uint32(len(p.streams))}.Build())
				if err != nil || d.GetGrant().GetGrantId() == "" {
					time.Sleep(time.Millisecond)
					continue
				}
				r := v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), MaxBackoffMillis: 1}
				for n, rec := range d.GetGrant().GetRecords() {
					switch {
					case rec.GetStreamId() == live:
						handled[i] = append(handled[i], rec.GetVersion())
						step := cellstate.Put(cellstate.StepPrefix(name, rec.GetPosition())+"mailed", "x", cellstate.Any)
						if err := cellstate.Apply(ctx, c, 0, step); err != nil {
							t.Error("step:", err)
						}
					case !mended.Load() && !slices.Contains(d.GetSkipped(), uint32(n)):
						r.Park = append(r.Park, v.ParkedEvent_builder{Position: rec.GetPosition(), Error: "no address"}.Build())
					}
				}
				_, _ = c.Ack(ctx, r.Build()) // Without it the events come again.
			}
		})
	}
	settled := func(parked int, behind uint64) {
		t.Helper()
		for {
			ps, err := c.SubscriberProgress(ctx, names)
			if err != nil {
				t.Fatalf("waiting for %d parked streams and %d events: %v", parked, behind, err)
			}
			if !slices.ContainsFunc(ps, func(at urdr.Progress) bool { return at.Parked != parked || at.Behind != behind }) {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	settled(1+len(gone), uint64(1+len(gone)))

	skipped := p.at[kept][0]
	var others, deletions sync.WaitGroup
	deleted := make(chan struct{})
	others.Go(func() {
		for {
			select {
			case <-deleted:
				return
			default:
			}
			if _, err := p.commit(ctx, live); err != nil {
				t.Error("add:", err)
				return
			}
		}
	})
	others.Go(func() {
		if _, err := p.skip(ctx, skipped); err != nil {
			t.Error("skip:", err)
		}
	})
	for _, id := range gone {
		deletions.Go(func() {
			if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id, IgnoredSubscribers: names}.Build()); err != nil {
				t.Errorf("delete %s: %v", id, err)
			}
		})
	}
	deletions.Wait()
	close(deleted)
	others.Wait()
	mended.Store(true)
	settled(0, 0)
	stop()
	workers.Wait()
	for i, name := range names {
		last := uint64(0)
		for _, version := range handled[i] {
			if version > last+1 {
				t.Fatalf("%s handled version %d after %d", name, version, last)
			}
			last = max(last, version)
		}
		if last != p.heads[live] {
			t.Errorf("%s handled the stream that stays up to version %d, want %d", name, last, p.heads[live])
		}
	}
}
