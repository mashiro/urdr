package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
	"google.golang.org/protobuf/proto"
)

func preloadGrant(t *testing.T, c urdr.Cell, count int, handle func(context.Context, urdr.Delivery[*load.CartEvent]) error) (*urdr.View, []string) {
	t.Helper()
	ctx := t.Context()
	app := urdr.New(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	r := urdr.NewView(app, "prefix", urdr.WithWorkers(1))
	urdr.Observe(r, stream, handle)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var written []string
	for i := range count {
		out, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: "cart", CommandId: strconv.Itoa(i), Sku: "tea", Quantity: 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		written = append(written, out.Token)
	}
	urdrtest.Run(t, app)
	return r, written
}

func cellRetryPrefix(t *testing.T, c urdr.Cell) {
	var first, failed atomic.Int32
	var ready atomic.Bool
	times := make(chan time.Time, 3)
	r, written := preloadGrant(t, c, 2, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
		if d.Version == 1 {
			first.Add(1)
			return nil
		}
		if ready.Load() {
			return nil
		}
		if failed.Add(1) <= 3 {
			times <- time.Now()
		}
		return connect.NewError(connect.CodeAborted, "retry later")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var start time.Time
	for range 3 {
		select {
		case at := <-times:
			if !start.IsZero() && at.Sub(start) < 90*time.Millisecond {
				t.Errorf("handler retried in %v", at.Sub(start))
			}
			start = at
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := r.Await(ctx, written[0]); err != nil {
		t.Error("completed prefix blocked", err)
	}
	ready.Store(true)
	if err := r.Await(ctx, written[1]); err != nil {
		t.Fatal(err)
	}
	if n := first.Load(); n != 1 {
		t.Errorf("first delivered %d times", n)
	}
}

func TestSlowGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slowGrant(t, urdrtest.NewCluster(), time.Minute)
	})
}

func slowGrant(t *testing.T, c urdr.Cell, delay time.Duration) {
	var calls atomic.Int32
	r, written := preloadGrant(t, c, 7, func(ctx context.Context, d urdr.Delivery[*load.CartEvent]) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			if n := calls.Add(1); uint64(n) != d.Version {
				t.Errorf("call %d got version %d", n, d.Version)
			}
			return nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*delay+2*time.Second)
	defer cancel()
	if err := r.Await(ctx, written[6]); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 7 {
		t.Fatal("missing events", calls.Load())
	}
}

type shortGrant struct {
	urdr.Cell
	partial atomic.Int32
}

func (c *shortGrant) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, err := c.Cell.PullDelivery(ctx, r)
	if g := d.GetGrant(); g.GetGrantId() != "" {
		g.SetMaxAgeMillis(200)
	}
	return d, err
}
func (c *shortGrant) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if r.GetThroughPosition() != "" {
		c.partial.Add(1)
	}
	return c.Cell.Ack(ctx, r)
}
func cellShortGrant(t *testing.T, c urdr.Cell) {
	g := &shortGrant{Cell: c}
	slowGrant(t, g, 45*time.Millisecond)
	if g.partial.Load() == 0 {
		t.Fatal("no prefix acknowledged before the renewal limit")
	}
}

func cellPrefixBounds(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	add := func(id string, after uint64) string {
		out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "bounds", Command: "add", CommandId: id, ExpectedVersion: after, Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return tokens.End(t, out.GetToken())
	}
	first := add("1", 0)
	next := add("2", 1)
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "bounds"}.Build()); err != nil {
		t.Fatal(err)
	}
	pull := func() *v.PullResponse {
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "bounds"}.Build())
		if err != nil || len(d.GetGrant().GetRecords()) != 2 {
			t.Fatal("unexpected grant", d, err)
		}
		return d.GetGrant()
	}
	g := pull()
	outside := add("3", 2)
	ack := func(through string) error {
		_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "bounds", GrantId: g.GetGrantId(), ThroughPosition: through}.Build())
		return err
	}
	if err := ack(outside); err == nil {
		t.Fatal("ack past grant end")
	}
	if err := ack(first); err != nil {
		t.Fatal(err)
	}
	if err := ack(next); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("accepted old grant", err)
	}
	g = pull()
	if g.GetRecords()[0].GetPosition() != next {
		t.Fatal("lost suffix")
	}
	if err := ack(first); err == nil {
		t.Fatal("ack before start")
	}
	if err := ack(""); err != nil {
		t.Fatal(err)
	}
}

// A slow external call can take a fixed amount of time even when the
// caller cancels it. Each call fits, but three do not fit in one grant.
func TestSlowUninterruptibleGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		r, written := preloadGrant(t, urdrtest.NewCluster(), 3, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
			time.Sleep(2 * time.Minute)
			calls.Add(1)
			return nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
		defer cancel()
		if err := r.Await(ctx, written[2]); err != nil || calls.Load() != 3 {
			t.Fatal(calls.Load(), err)
		}
	})
}

// The last call ignores cancellation and takes much longer than the mean.
// Starting it in the first grant would discard all completed work.
func TestSlowMixedGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		r, written := preloadGrant(t, urdrtest.NewCluster(), 101, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
			calls.Add(1)
			if d.Version == 101 {
				time.Sleep(150 * time.Second)
			} else {
				time.Sleep(2 * time.Second)
			}
			return nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		if err := r.Await(ctx, written[100]); err != nil || calls.Load() != 101 {
			t.Fatalf("calls %d: %v", calls.Load(), err)
		}
	})
}

func cellPauseDuringFailure(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls [5]atomic.Int32
	r, written := preloadGrant(t, c, len(calls), func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
		if calls[d.Version-1].Add(1) == 1 && d.Version == 4 {
			close(entered)
			select {
			case <-release:
				return connect.NewError(connect.CodeUnavailable, "failed during pause")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := ops.Pause(ctx, r); err != nil {
		t.Fatal(err)
	}
	close(release)
	wait, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if err := r.Await(wait, written[2]); err != nil {
		t.Error("completed prefix not acknowledged while paused", err)
	}
	if calls[3].Load() != 1 || calls[4].Load() != 0 {
		t.Fatal("suffix delivered during pause")
	}
	if err := ops.Resume(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := r.Await(ctx, written[4]); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int32{1, 1, 1, 2, 1} {
		if n := calls[i].Load(); n != want {
			t.Errorf("event %d: %d calls, want %d", i+1, n, want)
		}
	}
}

func cellDeletedPrefix(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	ev := v.DecidedEvent_builder{EventCase: "added"}.Build()
	_, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "gone", Command: "add", CommandId: "one", Events: []*v.DecidedEvent{ev, ev}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "bounds"}.Build()); err != nil {
		t.Fatal(err)
	}
	g, err := pullGrant(ctx, c, "bounds")
	if err != nil || len(g.GetRecords()) != 2 {
		t.Fatal(g, err)
	}
	if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "gone", IgnoredSubscribers: []string{"bounds"}}.Build()); err != nil {
		t.Fatal(err)
	}
	ack := v.AckRequest_builder{Subscriber: "bounds", GrantId: g.GetGrantId(), ThroughPosition: g.GetRecords()[0].GetPosition()}.Build()
	if _, err := c.Ack(ctx, ack); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("deleted prefix: %v, want Aborted", err)
	}
}

func appendCartEvent(t *testing.T, c urdr.Cell, version uint64) string {
	t.Helper()
	out, err := c.CommitDecision(t.Context(), v.CommitDecisionRequest_builder{
		StreamType: "cart", StreamId: "one", Command: "add", CommandId: strconv.FormatUint(version, 10),
		ExpectedVersion: version - 1, Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return tokens.End(t, out.GetToken())
}

func cellPauseBeforeStart(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	app := urdr.New(c)
	r := reacting.NewRelay(app, "paused", urdr.WithStart(urdr.FromNow()))
	if err := ops.Pause(ctx, r); err != nil {
		t.Fatal(err)
	}
	first := appendCartEvent(t, c, 1)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	second := appendCartEvent(t, c, 2)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	pull := func() *v.PullResponse {
		t.Helper()
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "paused"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return d.GetGrant()
	}
	if pull().GetGrantId() != "" {
		t.Fatal("start resumed paused subscriber")
	}
	if err := ops.Resume(ctx, r); err != nil {
		t.Fatal(err)
	}
	recs := pull().GetRecords()
	if len(recs) != 1 || recs[0].GetPosition() != second {
		t.Fatalf("expected only %s after start, got %v (history %s)", second, recs, first)
	}
}

type retryGrant struct{ urdr.Cell }

func (g retryGrant) PullDelivery(ctx context.Context, req *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, err := g.Cell.PullDelivery(ctx, req)
	if grant := d.GetGrant(); grant != nil {
		// The first failure's backoff exceeds the budget for a second event.
		grant.SetMaxAgeMillis(10)
	}
	return d, err
}

func cellResolvedPrefix(t *testing.T, c urdr.Cell) {
	var attempts atomic.Int32
	entered := make(chan struct{}, 1)
	r, written := preloadGrant(t, retryGrant{c}, 2, func(ctx context.Context, d urdr.Delivery[*load.CartEvent]) error {
		if d.Version == 1 {
			if attempts.Add(1) == 1 {
				return connect.NewError(connect.CodeAborted, "temporary")
			}
			return nil
		}
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
		}
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := r.Await(ctx, written[0]); err != nil {
		t.Fatal(err)
	}
	if f, err := c.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: "prefix"}.Build()); err != nil || f.GetFailure().GetPosition() == tokens.End(t, written[0]) {
		t.Fatal("acknowledged failure still active", f, err)
	}
	parked, err := c.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: "prefix"}.Build())
	if err != nil || slices.ContainsFunc(parked.GetStreams(), func(f *v.DeliveryFailure) bool { return f.GetPosition() == tokens.End(t, written[0]) }) {
		t.Fatal("acknowledged failure still listed", parked, err)
	}
}

// oldCellServer knows neither prepared requests nor effects.
type oldCellServer struct {
	urdrv1connect.UnimplementedCellInfoServiceHandler
	urdr.Cell
}

func (s oldCellServer) DescribeCell(context.Context, *v.DescribeCellRequest) (*v.DescribeCellResponse, error) {
	return v.DescribeCellResponse_builder{Positions: s.PositionInfo()}.Build(), nil
}

func (s oldCellServer) CommitDecision(ctx context.Context, req *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	req = proto.CloneOf(req)
	req.ClearEffect()
	req.SetGuardedCommandId("")
	return s.Cell.CommitDecision(ctx, req)
}

// Ack emulates a server that knows only subscriber and grant_id.
func (s oldCellServer) Ack(ctx context.Context, req *v.AckRequest) (*v.AckResponse, error) {
	return s.Cell.Ack(ctx, v.AckRequest_builder{Subscriber: req.GetSubscriber(), GrantId: req.GetGrantId()}.Build())
}

func cellOldServer(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	old := oldCellServer{Cell: c}
	s := connect.NewServer()
	urdrv1connect.RegisterCellInfoServiceHandler(s, old)
	urdrv1connect.RegisterClusterServiceHandler(s, old)
	legacy := http.NewServeMux()
	connecthttp.Mount(legacy, s)
	current := cluster.Handler(c)
	var downgraded atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if downgraded.Load() {
			legacy.ServeHTTP(w, req)
			return
		}
		current.ServeHTTP(w, req)
	}))
	defer srv.Close()
	client, err := urdr.Connect(ctx, srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	first, second := appendCartEvent(t, c, 1), appendCartEvent(t, c, 2)
	g, err := pullGrant(ctx, client, "old")
	if err != nil || len(g.GetRecords()) != 2 {
		t.Fatal(g, err)
	}
	// The server can change between discovery and Ack.
	downgraded.Store(true)
	if _, err := client.Ack(ctx, v.AckRequest_builder{Subscriber: "old", GrantId: g.GetGrantId(), ThroughPosition: first}.Build()); err == nil {
		t.Error("old server accepted prefix")
	}
	// It would decide the effect again on another stream.
	if out, err := client.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "sent", Command: "add", CommandId: "reaction/one", Effect: v.EffectSource_builder{Position: first, ProcessingId: "sender"}.Build(), Rejection: []byte("no")}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("the old server decided an effect: %v, %v", out, err)
	}
	failed := v.ParkedEvent_builder{Position: first, Error: "broken"}.Build()
	for _, ack := range []v.AckRequest_builder{{Park: []*v.ParkedEvent{failed}}, {Blocked: failed}} {
		ack.Subscriber, ack.GrantId = "old", g.GetGrantId()
		if _, err := client.Ack(ctx, ack.Build()); err == nil {
			t.Error("old server accepted a failure as handled")
		}
	}
	if p, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: "old", Position: second}.Build()); err != nil || p.GetPassed() {
		t.Errorf("unfinished event passed: %v, %v", p, err)
	}
	if err := client.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("migrate after downgrade: %v", err)
	}
	if _, err := urdr.Connect(ctx, srv.URL, srv.Client()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("accepted server without parked streams", err)
	}
}

// pullGrant pulls for a subscriber without a handler version.
func pullGrant(ctx context.Context, c interface {
	PullDelivery(context.Context, *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error)
}, name string) (*v.PullResponse, error) {
	d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name}.Build())
	return d.GetGrant(), err
}
