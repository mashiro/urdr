package urdr_test

import (
	"context"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/subscriber"
	"github.com/mashiro/urdr/urdrtest"
)

// observed is an App with everything that shows event IDs to others.
type observed struct {
	*fixture
	view   *urdr.View
	relay  *urdr.Relay
	broker *broker
	// copies is a Relay with a name of its own in each App.
	copies *urdr.Relay
	copied *broker
	ask    func(context.Context, *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error)
	mu     sync.Mutex
	seen   []string
}

func observe(t *testing.T, c urdr.Cell, view string) *observed {
	t.Helper()
	o := &observed{fixture: newFixtureFor(nil, func() urdr.Cell { return c }), broker: &broker{}, copied: &broker{}}
	o.view = urdr.NewView(o.app, view)
	urdr.Observe(o.view, o.accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.seen = append(o.seen, d.Position)
		return nil
	})
	o.relay = urdr.NewRelay(o.app, "broker", o.broker)
	urdr.Publish(o.relay, o.accounts)
	o.copies = urdr.NewRelay(o.app, view+"-copies", o.copied)
	urdr.Publish(o.copies, o.accounts)
	o.ask = urdr.StateQuery(o.accounts, (*testv1.GetAccountRequest).GetAccountId,
		func(a Account, _ context.Context, _ *testv1.GetAccountRequest) (*testv1.GetAccountResponse, error) {
			return testv1.GetAccountResponse_builder{Balance: a.Balance}.Build(), nil
		})
	o.migrate(t)
	return o
}

func (o *observed) delivered() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.seen)
}

func (o *observed) replayed(t *testing.T) []string {
	t.Helper()
	var out []string
	if err := o.accounts.Replay(t.Context(), func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		out = append(out, d.Position)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// followed reads n events as another application does, and returns the cursor
// after them.
func (o *observed) followed(t *testing.T, cursor string, n int) ([]string, string, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(awaitCtx(t))
	defer cancel()
	checkpoint := &cursorCheckpoint{cursor: cursor}
	var out []string
	err := subscriber.Run(ctx, eventClient(t, o.fixture), checkpoint, func(_ context.Context, e *urdrv1.Event) error {
		out = append(out, e.GetPosition())
		checkpoint.after = func() {
			if len(out) == n {
				cancel()
			}
		}
		return nil
	})
	return out, checkpoint.cursor, err
}

// cursorCheckpoint calls after when it saved the cursor of an event.
type cursorCheckpoint struct {
	cursor string
	after  func()
}

func (c *cursorCheckpoint) Load(context.Context) (string, error) { return c.cursor, nil }
func (c *cursorCheckpoint) Save(_ context.Context, cursor string) error {
	c.cursor = cursor
	if c.after != nil {
		c.after()
	}
	return nil
}

func epochOf(t *testing.T, position string) string {
	t.Helper()
	p, err := store.ParsePosition(position)
	if err != nil {
		t.Fatal(err)
	}
	return p.Epoch
}

// Every way to see an event must name it the same after a restore, and what a
// reader kept from before must be refused instead of naming a later event.
func TestEventIDsSurviveARestore(t *testing.T) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			_, c, restart := openTestCell(t, 4, 0, 0)
			connected := func(c urdr.Cell) urdr.Cell {
				if over == "direct" {
					return c
				}
				remote, err := remotetest.Cell(t, c)
				if err != nil {
					t.Fatal(err)
				}
				return remote
			}
			before := observe(t, connected(c), "list")
			stop := run(t, before.app)
			var old, tokens []string
			for i := range 3 {
				req := withID(depositReq("1", int64(i+1)), []string{"first", "second", "third"}[i])
				res, err := before.deposit.Execute(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				old, tokens = append(old, endOf(t, res.Token)), append(tokens, res.Token)
			}
			urdrtest.Settle(t, before.app)
			_, cursor, _ := before.followed(t, "", 3)
			admin := httptest.NewServer(before.app.AdminHandler(urdr.AdminStreams(before.accounts)))
			t.Cleanup(admin.Close)
			_, watched := wantWatched(t, watch(t, adminClientAt(admin.URL), urdrv1.WatchEventsRequest_builder{Latest: 3}.Build()), old...)
			if got := before.delivered(); !slices.Equal(got, old) {
				t.Fatalf("delivered %q, want %q", got, old)
			}
			balance := testv1.GetAccountRequest_builder{AccountId: "1"}.Build()
			if got, err := before.ask(ctx, balance); err != nil || got.GetBalance() != 6 {
				t.Fatalf("the balance is %v, %v; want 6", got, err)
			}
			stop()
			due := time.Now()
			bonus, err := scheduleNew(ctx, before.deposit, "bonus", due, depositReq("1", 100))
			if err != nil {
				t.Fatal(err)
			}

			after := observe(t, connected(restart(nil)), "late")
			// Another process of before went on. It can do nothing.
			if _, err := before.deposit.Execute(ctx, depositReq("1", 9)); connect.CodeOf(err) != connect.CodeAborted || !urdr.BeforeRestore(err) {
				t.Errorf("a command in the old process: %v", err)
			}
			// It has the state of the account, and no event came since.
			if got, err := before.ask(ctx, balance); !urdr.BeforeRestore(err) {
				t.Errorf("a query in the old process = %v, %v", got, err)
			}
			if err := before.app.Check(ctx); !urdr.BeforeRestore(err) {
				t.Errorf("Check in the old process: %v", err)
			}

			if got := after.replayed(t); !slices.Equal(got, old) {
				t.Fatalf("replayed %q, want %q", got, old)
			}
			for _, token := range tokens {
				if err := after.view.Await(ctx, token); connect.CodeOf(err) != connect.CodeInvalidArgument || !urdr.BeforeRestore(err) || urdr.TokenExpired(err) {
					t.Fatalf("an old token: %v", err)
				}
			}
			again, err := after.deposit.Execute(ctx, withID(depositReq("1", 1), "first"))
			if err != nil || again.Version != 1 || again.Token != tokens[0] {
				t.Fatalf("a command sent again = %+v, %v; want its first result", again, err)
			}
			if _, _, err := after.followed(t, cursor, 1); connect.CodeOf(err) != connect.CodeInvalidArgument || !urdr.BeforeRestore(err) {
				t.Fatalf("a cursor of a subscription from before: %v", err)
			}
			client := operatorClient(t, after.app, urdr.AdminStreams(after.accounts))
			held, err := client.ListScheduledCommands(ctx, &urdrv1.ListScheduledCommandsRequest{})
			if err != nil || len(held.GetCommands()) != 1 || !held.GetCommands()[0].GetHeld() {
				t.Fatalf("a schedule from before = %v, %v; want it held", held, err)
			}
			// Its outcome is still known, and a lost one is not made up.
			status, err := after.deposit.ScheduleAt(ctx, bonus, 0, due, depositReq("1", 100))
			wantStatus(t, "scheduling it again", status, err, urdr.ReservationScheduled, 1, 1)
			if !status.Held {
				t.Errorf("%+v, want it held", status)
			}
			lost := bonus
			lost.ID = "lost"
			_, err = after.deposit.ScheduleAt(ctx, lost, 0, due, depositReq("1", 100))
			wantReason(t, err, urdr.ReasonOutcomeUnknown)
			if _, err := watch(t, client, urdrv1.WatchEventsRequest_builder{Cursor: watched}.Build()).Receive(); connect.CodeOf(err) != connect.CodeInvalidArgument || !urdr.BeforeRestore(err) {
				t.Fatalf("a cursor of a watch from before: %v", err)
			}
			for i, at := range old {
				got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: at}.Build())
				if e := got.GetEvent().GetEvent(); err != nil || e.GetPosition() != at || e.GetVersion() != uint64(i+1) {
					t.Fatalf("the event at %q: %v, %v", at, got, err)
				}
			}

			// Every subscriber is paused, also one with a name that the backup does
			// not have. The relay goes on after the events it published.
			run(t, after.app)
			res, err := after.deposit.Execute(ctx, depositReq("1", 4))
			if err != nil {
				t.Fatal(err)
			}
			all := append(slices.Clone(old), endOf(t, res.Token))
			// The old process cannot tell these from the ones before the restore, so
			// it must not say that they are.
			_, latest, _ := after.followed(t, "", 4)
			subscription, err := eventClient(t, before.fixture).Subscribe(ctx, urdrv1.SubscribeRequest_builder{Cursor: latest}.Build())
			if err != nil {
				t.Fatal(err)
			}
			_, subscribed := subscription.Receive()
			_, looked := adminClientAt(admin.URL).GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: all[3]}.Build())
			_, watching := watch(t, adminClientAt(admin.URL), urdrv1.WatchEventsRequest_builder{Cursor: latest}.Build()).Receive()
			if err := before.view.Await(ctx, res.Token); connect.CodeOf(err) != connect.CodeAborted || !urdr.BeforeRestore(err) {
				t.Errorf("awaiting a new token in the old process: %v", err)
			}
			for what, err := range map[string]error{"cursor": subscribed, "cursor of a watch": watching, "position": looked} {
				if connect.CodeOf(err) != connect.CodeFailedPrecondition || !urdr.BeforeRestore(err) {
					t.Errorf("a new %s in the old process: %v", what, err)
				}
			}
			if epochOf(t, all[3]) == epochOf(t, old[0]) || epochOf(t, old[0]) != epochOf(t, old[2]) {
				t.Fatalf("epochs of %q", all)
			}
			paused := []interface {
				ops.Group
				Await(context.Context, string) error
			}{after.view, after.relay, after.copies}
			for _, s := range paused {
				short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
				err := s.Await(short, res.Token)
				cancel()
				if err == nil {
					t.Fatal("a subscriber got an event before its resume")
				}
			}
			if n := len(after.delivered()) + len(after.broker.messages()) + len(after.copied.messages()); n != 0 {
				t.Fatalf("paused subscribers got %d events", n)
			}
			for _, s := range paused {
				if err := ops.Resume(ctx, s); err != nil {
					t.Fatal(err)
				}
				if err := s.Await(ctx, res.Token); err != nil {
					t.Fatal(err)
				}
			}
			if got := append(ids(before.broker.messages()), ids(after.broker.messages())...); !slices.Equal(got, all) {
				t.Errorf("published %q, want %q", got, all)
			}
			if got := ids(after.copied.messages()); !slices.Equal(got, all) {
				t.Errorf("a new relay published %q, want %q", got, all)
			}
			if got := after.delivered(); !slices.Equal(got, all) {
				t.Errorf("a new subscriber got %q, want %q", got, all)
			}
			if got, _, _ := after.followed(t, "", 4); !slices.Equal(got, all) {
				t.Errorf("a new subscription got %q, want %q", got, all)
			}
			if got := after.replayed(t); !slices.Equal(got, all) {
				t.Errorf("replayed %q, want %q", got, all)
			}
			// A subscription connects again at an event from before the restore.
			first, cursor, _ := after.followed(t, "", 2)
			rest, _, _ := after.followed(t, cursor, 2)
			if got := append(first, rest...); !slices.Equal(got, all) {
				t.Errorf("two connections got %q, want %q", got, all)
			}
			log, err := logposition.Parse(after.cell.PositionInfo())
			if err != nil {
				t.Fatal(err)
			}
			// Nobody issued these, but their epochs fit the keys.
			for _, at := range all {
				p, err := store.ParsePosition(at)
				if err != nil {
					t.Fatal(err)
				}
				cursor := log.Cursor(map[int]string{p.Shard: log.At(p.Shard, p.Key+"\x00")})
				if got, _, err := after.followed(t, cursor, 1); connect.CodeOf(err) != connect.CodeInvalidArgument || urdr.BeforeRestore(err) || len(got) != 0 {
					t.Errorf("an impossible key: %q, %v, want InvalidArgument", got, err)
				}
			}
			wantWatched(t, watch(t, client, urdrv1.WatchEventsRequest_builder{Latest: 4}.Build()), all...)
		})
	}
}
