package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

type grantReads struct {
	urdr.Cell
	sweeps      atomic.Int64
	atomicCalls atomic.Int64
	lookups     atomic.Int64
	afterPull   atomic.Int64
	skipScans   atomic.Int64
}

func (c *grantReads) SweepUnique(ctx context.Context, r *v.SweepUniqueRequest) (*v.SweepUniqueResponse, error) {
	c.sweeps.Add(1)
	return c.Cell.SweepUnique(ctx, r)
}

func (c *grantReads) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	c.atomicCalls.Add(1)
	return c.Cell.CommitAtomic(ctx, r)
}

func (c *grantReads) LookupUnique(ctx context.Context, r *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error) {
	c.lookups.Add(1)
	return c.Cell.LookupUnique(ctx, r)
}

func (c *grantReads) GetState(ctx context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	if r.GetSubscriber() == "items" && len(r.GetKeys()) > 1 {
		c.afterPull.Add(1)
	}
	return c.Cell.GetState(ctx, r)
}

func (c *grantReads) ScanState(ctx context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	if r.GetPrefix() == cellstate.SkipKey("items", "") {
		c.skipScans.Add(1)
	}
	return c.Cell.ScanState(ctx, r)
}

func TestMemoryCell(t *testing.T) {
	testCell(t, func(*testing.T) urdr.Cell { return urdrtest.NewCluster("cart") })
}

func testCell(t *testing.T, open func(*testing.T) urdr.Cell) {
	for _, mode := range []string{"direct", "http"} {
		t.Run(mode, func(t *testing.T) {
			fresh := func(t *testing.T) urdr.Cell {
				t.Helper()
				c := open(t)
				if mode == "direct" {
					return c
				}
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				srv := httptest.NewServer(cluster.Handler(c))
				t.Cleanup(srv.Close)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				return remote
			}
			t.Run("delete-race", func(t *testing.T) { cellDeleteRace(t, fresh(t)) })
			t.Run("delete", func(t *testing.T) { cellDelete(t, fresh(t)) })
			t.Run("many-claims", func(t *testing.T) { cellManyClaims(t, fresh(t)) })
			t.Run("atomic-limits", func(t *testing.T) { cellClaimLimits(t, fresh(t)) })
			t.Run("atomic-order", func(t *testing.T) { cellAtomicOrder(t, fresh(t)) })
			t.Run("atomic-claims", func(t *testing.T) { cellClaims(t, fresh(t)) })
			t.Run("atomic", func(t *testing.T) { cellAtomic(t, fresh(t)) })
			t.Run("wide", func(t *testing.T) { cellWidePages(t, fresh(t)) })
			t.Run("contract", func(t *testing.T) { celltest.Run(t, fresh(t)) })
			t.Run("grant-control", func(t *testing.T) { grantControl(t, fresh(t)) })
			t.Run("pause-generation", func(t *testing.T) { testPauseGeneration(t, fresh(t), "failure") })
			t.Run("markers", func(t *testing.T) { cellTimerMarkers(t, fresh(t)) })
			t.Run("short", func(t *testing.T) { cellShortGrant(t, fresh(t)) })
			t.Run("bounds", func(t *testing.T) { cellPrefixBounds(t, fresh(t)) })
			t.Run("pause-failure", func(t *testing.T) { cellPauseDuringFailure(t, fresh(t)) })
			t.Run("deleted-prefix", func(t *testing.T) { cellDeletedPrefix(t, fresh(t)) })
			t.Run("prefix", func(t *testing.T) { cellRetryPrefix(t, fresh(t)) })
			t.Run("redelivery", func(t *testing.T) { cellRedelivery(t, fresh(t)) })
			t.Run("reactions", func(t *testing.T) { cellReactions(t, fresh(t)) })
			t.Run("operators", func(t *testing.T) { cellOperators(t, fresh(t)) })
			t.Run("app", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				reads := &grantReads{Cell: fresh(t)}
				app := urdr.New(reads)
				stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
				add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
				reactor := urdr.NewReactor(app, "items")
				seen := make(chan string, 1)
				urdr.Observe(reactor, stream, func(ctx context.Context, d urdr.Delivery[*load.CartEvent]) error {
					select {
					case seen <- d.Position:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				if err := app.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				urdrtest.Run(t, app)
				out, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: "cart", CommandId: "k", Sku: "tea", Quantity: 2}.Build())
				if err != nil || out.State.Lines["tea"] != 2 {
					t.Fatal(out, err)
				}
				if err := reactor.Await(ctx, out.Token); err != nil {
					t.Fatal(err)
				}
				urdrtest.Settle(t, app)
				if reads.sweeps.Load() != 0 || reads.atomicCalls.Load() != 0 || reads.lookups.Load() != 0 {
					t.Errorf("without Unique: sweeps %d, atomic commits %d, lookups %d, want zero", reads.sweeps.Load(), reads.atomicCalls.Load(), reads.lookups.Load())
				}
				if reads.afterPull.Load() != 0 || reads.skipScans.Load() != 0 {
					t.Errorf("separate grant reads %d, skip scans %d, want zero", reads.afterPull.Load(), reads.skipScans.Load())
				}
				if len(seen) != 1 || <-seen != out.Token {
					t.Fatal("wrong delivery")
				}
				var replayed []string
				err = stream.Replay(ctx, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
					replayed = append(replayed, d.Position)
					return nil
				})
				if err != nil || len(replayed) != 1 || replayed[0] != out.Token {
					t.Fatal(replayed, err)
				}
			})
		})
	}
}

func cellOperators(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	app := urdr.New(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	command := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	add := func(id string) string {
		t.Helper()
		resp, err := command.Execute(ctx, load.AddItemRequest_builder{CartId: "basket", CommandId: id, Sku: "tea", Quantity: 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return resp.Token
	}
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first := add("one")
	reactor := urdr.NewReactor(app, "fresh", urdr.WithNewEventsOnly())
	seen := make(chan string, 3)
	urdr.Observe(reactor, stream, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error { seen <- d.Position; return nil })
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	admin := httptest.NewServer(app.AdminHandler(urdr.AdminStreams(stream)))
	defer admin.Close()
	ops := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(admin.Client(), admin.URL)))
	if _, err := ops.PauseReactor(ctx, v.PauseReactorRequest_builder{Name: "fresh"}.Build()); err != nil {
		t.Fatal(err)
	}
	second := add("two")
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	status, err := ops.GetStatus(ctx, &v.GetStatusRequest{})
	if err != nil || len(status.GetReactors()) != 1 || !status.GetReactors()[0].GetPaused() || status.GetReactors()[0].GetBehind() != 1 {
		t.Fatal(status, err)
	}
	if _, err := ops.ResumeReactor(ctx, v.ResumeReactorRequest_builder{Name: "fresh"}.Build()); err != nil {
		t.Fatal(err)
	}
	if err := reactor.Await(ctx, second); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || <-seen != second {
		t.Fatal("new subscriber started at wrong position")
	}
	event, err := ops.GetEvent(ctx, v.GetEventRequest_builder{EventKey: first}.Build())
	if err != nil || event.GetEvent().GetEvent().GetEventKey() != first {
		t.Fatal(event, err)
	}
	activity, err := ops.GetActivity(ctx, &v.GetActivityRequest{})
	if err != nil || activity.GetTotalEvents() != 2 {
		t.Fatal(activity, err)
	}
	watch, err := ops.WatchEvents(ctx, v.WatchEventsRequest_builder{Latest: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watch.Close() }()
	latest, err := watch.Receive()
	if err != nil || latest.GetEvent().GetEvent().GetEventKey() != second {
		t.Fatal(latest, err)
	}
	if checkpoint, err := watch.Receive(); err != nil || checkpoint.GetCursor() != latest.GetCursor() {
		t.Fatal(checkpoint, err)
	}
	third := add("three")
	next, err := watch.Receive()
	if err != nil || next.GetEvent().GetEvent().GetEventKey() != third {
		t.Fatal(next, err)
	}
	server := httptest.NewServer(app.Handler(urdr.ServeEvents(stream)))
	defer server.Close()
	external := urdrv1connect.NewEventServiceClient(connect.NewClient(connecthttp.NewTransport(server.Client(), server.URL)))
	sub, err := external.Subscribe(ctx, v.SubscribeRequest_builder{Cursor: latest.GetCursor()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	published, err := sub.Receive()
	if err != nil || published.GetEvent().GetEventKey() != third {
		t.Fatal(published, err)
	}
}

func cellReactions(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	app := urdr.New(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	command := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	r := urdr.NewReactor(app, "react/once")
	var calls, steps atomic.Int32
	var retry atomic.Bool
	urdr.React(r, stream, func(ctx context.Context, re urdr.Reaction[*load.CartEvent]) error {
		if re.ID != "src" {
			return nil
		}
		calls.Add(1)
		if err := urdr.Step(ctx, re, "pay", func(context.Context) error { steps.Add(1); return nil }); err != nil {
			return err
		}
		_, rej, err := command.Send(ctx, re, load.AddItemRequest_builder{CartId: "dst", Sku: "tea", Quantity: 3}.Build())
		if err != nil {
			return err
		}
		if rej != nil {
			return rej
		}
		if !retry.Load() {
			return urdr.Skip(errors.New("later"))
		}
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	out, err := command.Execute(ctx, load.AddItemRequest_builder{CartId: "src", CommandId: "start", Sku: "tea", Quantity: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, out.Token); err != nil {
		t.Fatal(err)
	}
	skipped, next, err := r.Skipped(ctx, "", 1)
	if err != nil || len(skipped) != 1 || next != "" || skipped[0].Position != out.Token {
		t.Fatal(skipped, next, err)
	}
	retry.Store(true)
	if err := r.Retry(ctx, out.Token); err != nil {
		t.Fatal(err)
	}
	if steps.Load() != 1 || calls.Load() != 2 {
		t.Fatal(steps.Load(), calls.Load())
	}
	state, n, err := stream.StateAt(ctx, "dst", 0)
	if err != nil || n != 1 || state.Lines["tea"] != 3 {
		t.Fatal(n, state, err)
	}
	if list, _, err := r.Skipped(ctx, "", 1); err != nil || len(list) != 0 {
		t.Fatal(list, err)
	}
}

func cellTimerMarkers(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	appendEvent := func(id string, version uint64) string {
		t.Helper()
		res, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{
			StreamType: "cart", StreamId: "a", Command: "add", CommandId: id, ExpectedVersion: version,
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte("event")}.Build()},
		}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return res.GetToken()
	}
	p, q := appendEvent("one", 0), appendEvent("two", 1)
	at := time.UnixMicro(1800000000000000)
	due := time.Unix(1, 0)
	change := func(name, pos string, sc *store.Scheduled) {
		t.Helper()
		if err := cellstate.ChangeTimer(ctx, c, name, pos, at, sc); err != nil {
			t.Fatal(err)
		}
	}
	canceled := store.TimerName("reminder", "x.v1.Notify", "remind/a")
	fired := store.TimerName("reminder", "x.v1.Notify", "remind/b")
	schedule := func(name string) {
		t.Helper()
		change(name, p, &store.Scheduled{Key: name, Due: due, Data: []byte("payload")})
	}
	schedule(canceled)
	change(canceled, q, nil)
	schedule(canceled)
	schedule(fired)
	var calls int
	fire := func(sc store.Scheduled) bool {
		if sc.Key != fired || string(sc.Data) != "payload" {
			t.Fatal(sc)
		}
		calls++
		return true
	}
	for j := range c.Shards() {
		if err := cellstate.FireDue(ctx, c, j, "timer-test", func(int) {}, fire); err != nil {
			t.Fatal(err)
		}
	}
	schedule(fired)
	if calls != 1 {
		t.Fatal(calls)
	}
	want := map[string]string{"timer/" + canceled: q, "timer/" + fired: p}
	for j := range c.Shards() {
		if entries, err := cellstate.Scan(ctx, c, j, "due/", "", 1); err != nil || len(entries) != 0 {
			t.Fatal(entries, err)
		}
		err := cellstate.Walk(ctx, c, j, "timer/", func(e *v.StateEntry) error {
			var m cellstate.Timer
			if err := cellstate.Decode(e, &m); err != nil {
				return err
			}
			if m.Position == "" || m.Position != want[e.GetKey()] || m.Micros != at.UnixMicro() || m.Schedule != nil {
				t.Fatal(e)
			}
			t.Logf("marker shard=%d key=%d position=%d value=%d version=%d", j, len(e.GetKey()), len(m.Position), len(e.GetValue()), e.GetVersion())
			delete(want, e.GetKey())
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(want) != 0 {
		t.Fatal(want)
	}
}

func testPauseGeneration(t *testing.T, c urdr.Cell, message string) {
	ctx := t.Context()
	const sub = "backoff"
	key := cellstate.Failing(sub)
	fail := cellstate.Put(key, cellstate.Failure{Position: "p", Error: message}, 0)
	for j := range c.Shards() {
		if err := cellstate.Apply(ctx, c, j, fail); err != nil {
			t.Fatal(err)
		}
	}
	for i, paused := range []bool{true, false} {
		start := time.Now()
		_, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub, Paused: paused, Actor: "ops"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("paused=%t shards=%d failureBytes=%d elapsed=%v", paused, c.Shards(), len(message)*c.Shards(), time.Since(start))
		stale := v.ApplyStateRequest_builder{Shard: 1, Subscriber: sub, Generation: 0, Changes: []*v.StateChange{cellstate.Delete(key, 1)}}.Build()
		if _, err := c.ApplyState(ctx, stale); connect.CodeOf(err) != connect.CodeAborted {
			t.Fatal("stale change", err)
		}
		state, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: 1, Subscriber: sub, Keys: []string{key}}.Build())
		if err != nil || state.GetGeneration() != uint64(i+1) || state.GetPaused() != paused || state.GetEntries()[0].GetVersion() != 1 {
			t.Fatal("pause rewrote failure or missed generation", err)
		}
		if _, _, _, err := cellstate.FailureAt(ctx, c, sub, ""); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal("old failure still active", err)
		}
	}
	ops, err := cellstate.Requests(ctx, c, store.RequestFilter{Name: sub})
	if err != nil || len(ops) != 2 || ops[0].Actor != "ops" || ops[0].Kind != store.RequestResume || ops[1].Kind != store.RequestPause {
		t.Fatal(ops, err)
	}
}

// cellRedelivery fails the second event of one grant. The handler only has
// the reaction and an external effect, and no access to the storage client.
func cellRedelivery(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	app := urdr.New(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	reactor := urdr.NewReactor(app, "redelivery", urdr.WithWorkers(1))
	var first, second, effects atomic.Int32
	urdr.React(reactor, stream, func(ctx context.Context, r urdr.Reaction[*load.CartEvent]) error {
		if r.Version == 1 {
			first.Add(1)
			return urdr.Step(ctx, r, "pay", func(context.Context) error { effects.Add(1); return nil })
		}
		if second.Add(1) == 1 {
			return errors.New("offline")
		}
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var token string
	for _, id := range []string{"one", "two"} {
		out, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: "one", CommandId: id, Sku: "tea", Quantity: 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		token = out.Token
	}
	urdrtest.Run(t, app)
	if err := reactor.Await(ctx, token); err != nil {
		t.Fatal(err)
	}
	if first.Load() != 1 || second.Load() != 2 || effects.Load() != 1 {
		t.Fatal(first.Load(), second.Load(), effects.Load())
	}
}

func TestNewCellApp(t *testing.T) {
	c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{OutcomeRetention: time.Millisecond}, "cart")
	app := urdr.New(c)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
}
