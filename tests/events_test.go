package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/subscriber"
)

// eventClient returns a client of an EventService exposing the accounts, or
// what exposed names.
func eventClient(t *testing.T, f *fixture, exposed ...urdr.Exposed) urdrv1connect.EventServiceClient {
	t.Helper()
	if len(exposed) == 0 {
		exposed = []urdr.Exposed{f.accounts}
	}
	mux := http.NewServeMux()
	server := connect.NewServer()
	urdrv1connect.RegisterEventServiceHandler(server, urdr.NewEventService(f.app, exposed...))
	connecthttp.Mount(mux, server)
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return urdrv1connect.NewEventServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
}

// receive reads n events from the subscription.
func receive(t *testing.T, stream urdrv1connect.EventServiceSubscribeClientStream, n int) []*urdrv1.Event {
	t.Helper()
	var events []*urdrv1.Event
	for len(events) < n {
		msg, err := stream.Receive()
		if err != nil {
			t.Fatalf("the subscription ended: %v", err)
		}
		if msg.HasEvent() {
			events = append(events, msg.GetEvent())
		}
	}
	return events
}

func TestSubscriptionSendsStoredAndNewEvents(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx := awaitCtx(t)
	run(t, f.app)
	client := eventClient(t, f)

	first, err := f.deposit.Execute(ctx, depositReq("1", 10))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := receive(t, stream, 1)
	// An event stored after subscribing arrives too.
	second, err := f.withdraw.Execute(ctx, withdrawReq("1", 4))
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, receive(t, stream, 1)...)

	if got[0].GetPosition() != endOf(t, first.Token) || got[1].GetPosition() != endOf(t, second.Token) {
		t.Fatalf("positions = %q, %q; want %q, %q", got[0].GetPosition(), got[1].GetPosition(), endOf(t, first.Token), endOf(t, second.Token))
	}
	e := got[1]
	if e.GetStreamType() != "account" || e.GetStreamId() != "1" || e.GetVersion() != 2 || time.Since(e.GetRecordedAt().AsTime()) > time.Minute {
		t.Errorf("event = %v", e)
	}
	var event testv1.AccountEvent
	if err := e.GetEvent().UnmarshalTo(&event); err != nil {
		t.Fatal(err)
	}
	if event.GetWithdrawn().GetAmount() != 4 {
		t.Errorf("event = %v, want a withdrawal of 4", &event)
	}
}

func TestSubscriptionResumesAfterAPosition(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx := awaitCtx(t)
	client := eventClient(t, f)

	var tokens []string
	for _, amount := range []int64{1, 2, 3} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, endOf(t, res.Token))
	}
	firstStream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := firstStream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	cur0 := msg.GetCursor()
	_ = firstStream.Close()

	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Cursor: cur0}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := receive(t, stream, 2)
	if got[0].GetPosition() != tokens[1] || got[1].GetPosition() != tokens[2] {
		t.Errorf("positions = %q, %q; want %q, %q", got[0].GetPosition(), got[1].GetPosition(), tokens[1], tokens[2])
	}
}

func TestSubscriptionAfterAnUnknownPositionIsRefused(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx := awaitCtx(t)
	client := eventClient(t, f)

	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Cursor: unknownCursor(f.cell)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	_, err = stream.Receive()
	wantCode(t, err, connect.CodeInvalidArgument)
}

// zeroWithdrawals returns the position of the last withdrawal.
func zeroWithdrawals(ctx context.Context, t *testing.T, f *fixture, n int) string {
	t.Helper()
	var last string
	for range n {
		res, err := f.withdraw.Execute(ctx, withdrawReq("1", 0))
		if err != nil {
			t.Fatal(err)
		}
		last = endOf(t, res.Token)
	}
	return last
}

// receiveResponses keeps checkpoints in their original positions among events.
func receiveResponses(t *testing.T, stream urdrv1connect.EventServiceSubscribeClientStream, n int) []*urdrv1.SubscribeResponse {
	t.Helper()
	responses := make([]*urdrv1.SubscribeResponse, n)
	for i := range responses {
		msg, err := stream.Receive()
		if err != nil {
			t.Fatal(err)
		}
		responses[i] = msg
	}
	return responses
}

func TestASubscriptionSendsOnlyTheEventsAskedFor(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)
	setupCtx := t.Context()

	if _, err := f.open.Execute(setupCtx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// Enough left out in a row for a checkpoint.
	last := zeroWithdrawals(setupCtx, t, f, 100)
	deposited, err := f.deposit.Execute(setupCtx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	ctx := awaitCtx(t)
	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{
		StreamTypes: []string{"account"}, Events: []string{"account.opened", "account.deposited"}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := receiveResponses(t, stream, 3)
	cp := cursorAt(t, f.cell, got[1].GetCursor(), last)
	if got[0].GetEvent().GetVersion() != 1 || got[1].HasEvent() || cp != last || got[2].GetEvent().GetPosition() != endOf(t, deposited.Token) {
		t.Errorf("got %v; want the opening, a checkpoint at %s, and the deposit %s", got, last, endOf(t, deposited.Token))
	}

	for _, req := range []*urdrv1.SubscribeRequest{
		urdrv1.SubscribeRequest_builder{StreamTypes: []string{"secret"}}.Build(),
		urdrv1.SubscribeRequest_builder{Events: []string{"account.closed"}}.Build(),
	} {
		stream, err := client.Subscribe(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = stream.Receive()
		wantCode(t, err, connect.CodeInvalidArgument)
		_ = stream.Close()
	}
}

// memoryCheckpoint keeps a subscriber's cursor in memory.
type memoryCheckpoint struct {
	mu     sync.Mutex
	cursor string
}

func (c *memoryCheckpoint) Load(context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cursor, nil
}

func (c *memoryCheckpoint) Save(_ context.Context, cur string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cursor = cur
	return nil
}

func cursorAt(t *testing.T, cell urdr.Cell, cursor, pos string) string {
	t.Helper()
	l, err := logposition.Parse(cell.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	cur, err := l.DecodeCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	j, err := cell.ShardOf(pos)
	if err != nil {
		t.Fatal(err)
	}
	return cur[j]
}

func (c *memoryCheckpoint) reached(t *testing.T, cell urdr.Cell, token string) bool {
	t.Helper()
	c.mu.Lock()
	raw := c.cursor
	c.mu.Unlock()
	if raw == "" {
		return false
	}
	n, ok := cell.ComparePositions(cursorAt(t, cell, raw, token), token)
	return ok && n >= 0
}

func TestASubscriberHandlesEachEventAndKeepsItsPlace(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(awaitCtx(t))
	defer cancel()
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)
	last := deposits(t, f, 1, 2)
	if _, err := f.withdraw.Execute(ctx, withdrawReq("1", 1)); err != nil {
		t.Fatal(err)
	}

	cp := &memoryCheckpoint{}
	var mu sync.Mutex
	var amounts []int64
	failed := false
	done := make(chan error, 1)
	go func() {
		done <- subscriber.Run(ctx, client, cp, subscriber.Of(func(_ context.Context, _ *urdrv1.Event, event *testv1.AccountEvent) error {
			mu.Lock()
			defer mu.Unlock()
			if !failed {
				failed = true
				return errors.New("down for a moment") // retried
			}
			amounts = append(amounts, event.GetDeposited().GetAmount())
			return nil
		}), subscriber.Events("account.deposited"))
	}()
	eventually(t, "the subscriber reaches the last deposit", func() bool { return cp.reached(t, f.cell, endOf(t, last.Token)) })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("Run() = %v, want context.Canceled", err)
	}
	if len(amounts) != 2 || amounts[0] != 1 || amounts[1] != 2 {
		t.Errorf("amounts = %v, want 1, 2", amounts)
	}
}

func TestASubscriptionResumesAfterADeletedEvent(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)
	gone, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	goneKey, err := f.cell.ShardOf(endOf(t, gone.Token))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	kept, err := f.deposit.Execute(ctx, depositReq("2", 1))
	if err != nil {
		t.Fatal(err)
	}
	l, err := logposition.Parse(f.cell.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Cursor: l.Cursor(map[int]string{goneKey: endOf(t, gone.Token)})}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if got := receive(t, stream, 1); got[0].GetPosition() != endOf(t, kept.Token) {
		t.Errorf("got %v, want the event after the deleted one", got)
	}
}

// A client can make a cursor with a valid checksum. A key that the storage
// never issues is refused before the first event, on a shard that the
// subscription leaves out too: its position would come back with each event.
func TestASubscriptionRefusesACursorTheCellCannotHaveIssued(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)
	log, err := logposition.Parse(f.cell.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	// Events on two shards, so that one can be left out.
	var ends []string
	for i := 0; len(ends) < 2; i++ {
		done, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		if end := endOf(t, done.Token); len(ends) == 0 || shardOf(t, log, end) != shardOf(t, log, ends[0]) {
			ends = append(ends, end)
		}
	}
	read, other := shardOf(t, log, ends[0]), shardOf(t, log, ends[1])
	subscribe := func(at string, shards ...uint32) ([]*urdrv1.SubscribeResponse, error) {
		stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Cursor: log.Cursor(map[int]string{other: at}), Shards: shards}.Build())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = stream.Close() }()
		msg, err := stream.Receive()
		if err != nil {
			return nil, err
		}
		return []*urdrv1.SubscribeResponse{msg}, nil
	}
	issued, err := store.ParsePosition(ends[1])
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"\x00", issued.Key[:len(issued.Key)-1], strings.Repeat("\x00", store.MaxKey)} {
		bad := issued
		bad.Key = key
		for _, shards := range [][]uint32{nil, {uint32(read)}} {
			if got, err := subscribe(bad.String(), shards...); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("the key %q with the shards %v: %v, %v, want InvalidArgument and no event", key, shards, got, err)
			}
		}
	}
	got, err := subscribe(ends[1], uint32(read))
	if err != nil || cursorAt(t, f.cell, got[0].GetCursor(), ends[1]) != ends[1] {
		t.Errorf("a cursor with an event of a shard that is left out: %v, %v; want it back", got, err)
	}
}

func shardOf(t *testing.T, log logposition.Log, position string) int {
	t.Helper()
	j, err := log.ShardOf(position)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// publicAccount translates an account's events into what other services
// get: no email, every change of the balance in cents, and no zero change.
func publicAccount(e urdr.Envelope[*testv1.AccountEvent]) (*testv1.PublicAccountEvent, bool) {
	var cents int64
	switch e.Event.WhichEvent() {
	case testv1.AccountEvent_Opened_case:
		return testv1.PublicAccountEvent_builder{Opened: &testv1.AccountOpened{}}.Build(), true
	case testv1.AccountEvent_Deposited_case:
		cents = e.Event.GetDeposited().GetAmount() * 100
	case testv1.AccountEvent_Withdrawn_case:
		cents = -e.Event.GetWithdrawn().GetAmount() * 100
	case testv1.AccountEvent_MoneyIn_case:
		cents = e.Event.GetMoneyIn().GetCents()
	}
	if cents == 0 {
		return nil, false
	}
	return testv1.PublicAccountEvent_builder{BalanceChanged: testv1.BalanceChanged_builder{Cents: cents}.Build()}.Build(), true
}

func TestAnExposedStreamTypeSendsItsTranslation(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.accounts.Upcast("v1", depositsInCents)
	f.migrate(t)
	client := eventClient(t, f, urdr.Expose(f.accounts, publicAccount))

	opened, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5)) // upcast to MoneyIn
	if err != nil {
		t.Fatal(err)
	}
	// Enough left out in a row by the translation for a checkpoint.
	last := zeroWithdrawals(ctx, t, f, 100)
	withdrawn, err := f.withdraw.Execute(ctx, withdrawReq("1", 2))
	if err != nil {
		t.Fatal(err)
	}

	stream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := receiveResponses(t, stream, 4)
	opening := testv1.PublicAccountEvent_builder{Opened: &testv1.AccountOpened{}}.Build()
	change := func(cents int64) *testv1.PublicAccountEvent {
		return testv1.PublicAccountEvent_builder{BalanceChanged: testv1.BalanceChanged_builder{Cents: cents}.Build()}.Build()
	}
	want := []struct {
		key     string
		version uint64
		event   *testv1.PublicAccountEvent // nil for a checkpoint
	}{
		{endOf(t, opened.Token), 1, opening},
		{endOf(t, deposited.Token), 2, change(500)},
		{last, 0, nil},
		{endOf(t, withdrawn.Token), withdrawn.Version, change(-200)},
	}
	for i, msg := range got {
		w := want[i]
		if w.event == nil {
			if cursorAt(t, f.cell, msg.GetCursor(), w.key) != w.key || msg.HasEvent() {
				t.Errorf("sent %d = %v, want a checkpoint at %s", i, msg, w.key)
			}
			continue
		}
		e := msg.GetEvent()
		event, err := subscriber.Decode[*testv1.PublicAccountEvent](e)
		if err != nil {
			t.Fatalf("sent %d = %v: %v", i, msg, err)
		}
		if e.GetEvent().GetTypeUrl() != "type.googleapis.com/urdrtest.v1.PublicAccountEvent" || e.GetStreamType() != "account" || e.GetStreamId() != "1" ||
			e.GetPosition() != w.key || e.GetVersion() != w.version || !proto.Equal(event, w.event) {
			t.Errorf("sent %d = %v, want %v at %s, version %d", i, e, w.event, w.key, w.version)
		}
	}

	// Subscribers ask for the translation's cases, not the stream type's.
	cases, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Events: []string{"account.balance_changed"}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cases.Close() }()
	if got := receive(t, cases, 1); got[0].GetPosition() != endOf(t, deposited.Token) {
		t.Errorf("got %v, want the deposit first", got)
	}
	refused, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Events: []string{"account.deposited"}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = refused.Close() }()
	_, err = refused.Receive()
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestATranslationToNoCaseFailsTheSubscription(t *testing.T) {
	t.Parallel()
	for name, union := range map[string]*testv1.PublicAccountEvent{
		"nil":     nil,
		"no case": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			f.migrate(t)
			client := eventClient(t, f, urdr.Expose(f.accounts, func(urdr.Envelope[*testv1.AccountEvent]) (*testv1.PublicAccountEvent, bool) {
				return union, true
			}))
			deposits(t, f, 1)
			stream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = stream.Close() }()
			_, err = stream.Receive()
			wantCode(t, err, connect.CodeInternal)
		})
	}
}

func TestATranslationLeavesOutTheCommandAndTheActor(t *testing.T) {
	t.Parallel()
	ctx := urdr.WithCorrelationID(urdr.WithActor(awaitCtx(t), "alice"), "request-1")
	f := newFixture(t)
	f.migrate(t)
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []urdr.Exposed{f.accounts, urdr.Expose(f.accounts, publicAccount)} {
		stream, err := eventClient(t, f, x).Subscribe(ctx, &urdrv1.SubscribeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = stream.Close() }()
		m := receive(t, stream, 1)[0].GetMetadata()
		if _, asStored := x.(*urdr.Stream[Account, *testv1.AccountEvent]); asStored {
			if m.GetCommand() == "" || m.GetActor() != "alice" {
				t.Errorf("metadata as stored = %v, want the command and alice", m)
			}
		} else if m.GetCommand() != "" || m.GetActor() != "" {
			t.Errorf("metadata translated = %v, want no command or actor", m)
		}
		if m.GetCorrelationId() != "request-1" || m.GetRunId() == "" {
			t.Errorf("metadata = %v, want the correlation id and the run (event at %s)", m, endOf(t, deposited.Token))
		}
	}
}

func TestExposingMisusePanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	if v := panics(func() {
		urdr.Expose(f.accounts, func(urdr.Envelope[*testv1.AccountEvent]) (*testv1.Opened, bool) { return nil, false })
	}); v == nil {
		t.Error("Expose into a message that is not a union did not panic")
	}
	if v := panics(func() {
		urdr.Expose(f.accounts, func(urdr.Envelope[*testv1.AccountEvent]) (proto.Message, bool) { return nil, false })
	}); v == nil || !strings.Contains(fmt.Sprint(v), "not a message type") {
		t.Errorf("Expose into proto.Message panicked with %v, want that it is not a message type", v)
	}
	if v := panics(func() {
		urdr.NewEventService(f.app, f.accounts, urdr.Expose(f.accounts, publicAccount))
	}); v == nil {
		t.Error("exposing a stream type twice did not panic")
	}
}

// TestAuthorizedStreamTypesGoOnlyToTheSubscribersLetIn: a subscription
// naming a stream type its subscriber is not let in to ends with the
// check's error; one naming none gets the stream types it is let in to.
func TestAuthorizedStreamTypesGoOnlyToTheSubscribersLetIn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	ledger := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "ledger")
	f.migrate(t)
	// The ledger's events come from another process, as the account
	// request is bound here already.
	other := urdr.New(f.another())
	openLedger := urdr.NewCommand(urdr.NewStream[Account, *testv1.AccountEvent](other, "ledger"),
		(*testv1.OpenRequest).GetAccountId, Account.OpenAccount)
	as := func(actor string) func(context.Context) *connect.Error {
		return func(ctx context.Context) *connect.Error {
			if urdr.ActorFrom(ctx) != actor {
				return connect.NewError(connect.CodePermissionDenied, "not "+actor)
			}
			return nil
		}
	}
	// Accounts go to alice; the ledger, translated, to alice and then bob
	// too, through two checks.
	server := connect.NewServer()
	urdrv1connect.RegisterEventServiceHandler(server, urdr.NewEventService(f.app,
		urdr.Authorized(f.accounts, as("alice")),
		urdr.Authorized(urdr.Authorized(urdr.Expose(ledger, publicAccount), func(ctx context.Context) *connect.Error {
			switch urdr.ActorFrom(ctx) {
			case "alice", "bob":
				return nil
			case "dave":
				return connect.NewError(connect.CodeUnavailable, "the directory is down")
			}
			return connect.NewError(connect.CodePermissionDenied, "not alice or bob")
		}), func(ctx context.Context) *connect.Error {
			if urdr.ActorFrom(ctx) == "" {
				return connect.NewError(connect.CodeUnauthenticated, "sign in")
			}
			return nil
		}),
	))
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(urdr.WithActor(r.Context(), r.Header.Get("X-Actor"))))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	client := func(actor string) urdrv1connect.EventServiceClient {
		c := &http.Client{Transport: actorTransport{actor, srv.Client().Transport}}
		return urdrv1connect.NewEventServiceClient(connect.NewClient(connecthttp.NewTransport(c, srv.URL)))
	}

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := openLedger.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	first := func(actor string, req *urdrv1.SubscribeRequest) (*urdrv1.Event, error) {
		stream, err := client(actor).Subscribe(ctx, req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = stream.Close() }()
		for {
			msg, err := stream.Receive()
			if err != nil || msg.HasEvent() {
				return msg.GetEvent(), err
			}
		}
	}
	all := &urdrv1.SubscribeRequest{}
	if e, err := first("alice", all); err != nil || e.GetStreamType() != "account" {
		t.Errorf("alice got %v, %v; want the account first", e, err)
	}
	// bob is not let in to the accounts, so he gets the ledger alone.
	if e, err := first("bob", all); err != nil || e.GetStreamType() != "ledger" {
		t.Errorf("bob got %v, %v; want the ledger", e, err)
	}
	_, err := first("bob", urdrv1.SubscribeRequest_builder{StreamTypes: []string{"account"}}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
	_, err = first("bob", urdrv1.SubscribeRequest_builder{Events: []string{"account.opened"}}.Build())
	wantCode(t, err, connect.CodePermissionDenied)
	if e, err := first("bob", urdrv1.SubscribeRequest_builder{Events: []string{"ledger.opened"}}.Build()); err != nil || e.GetStreamType() != "ledger" {
		t.Errorf("bob got %v, %v; want the ledger's opening", e, err)
	}
	// Let in to nothing, carol gets the first error, in the stream types'
	// order; an anonymous subscriber gets the outer check's.
	_, err = first("carol", all)
	if ce := new(connect.Error); !errors.As(err, &ce) || ce.Message() != "not alice" {
		t.Errorf("carol got %v, want the account's denial", err)
	}
	// A check failing otherwise ends the subscription, rather than leave
	// the ledger out.
	_, err = first("dave", all)
	wantCode(t, err, connect.CodeUnavailable)
	_, err = first("", urdrv1.SubscribeRequest_builder{StreamTypes: []string{"ledger"}}.Build())
	wantCode(t, err, connect.CodeUnauthenticated)

	if v := panics(func() { urdr.Authorized(f.accounts, nil) }); v == nil {
		t.Error("Authorized with a nil check did not panic")
	}
}

// actorTransport names the actor in each request, for a server reading
// it from X-Actor.
type actorTransport struct {
	actor string
	next  http.RoundTripper
}

func (a actorTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("X-Actor", a.actor)
	return a.next.RoundTrip(r)
}

func TestASubscriberNamingAShardTwiceReceivesItsEventsOnce(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)
	cp := &memoryCheckpoint{}
	// The second subscriber starts from the first one's checkpoint.
	for round := range int64(2) {
		last := deposits(t, f, 2*round+1, 2*round+2)
		shard, err := f.cell.ShardOf(endOf(t, last.Token))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(awaitCtx(t))
		var amounts []int64
		done := make(chan error, 1)
		go func() {
			done <- subscriber.Run(ctx, client, cp, subscriber.Of(func(_ context.Context, _ *urdrv1.Event, event *testv1.AccountEvent) error {
				amounts = append(amounts, event.GetDeposited().GetAmount())
				return nil
			}), subscriber.Shards(uint32(shard), uint32(shard)), subscriber.Shards(uint32(shard)))
		}()
		eventually(t, "the subscriber reaches the last deposit", func() bool { return cp.reached(t, f.cell, endOf(t, last.Token)) })
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run() = %v, want context.Canceled", err)
		}
		if want := []int64{2*round + 1, 2*round + 2}; !slices.Equal(amounts, want) {
			t.Errorf("round %d received %v, want %v", round, amounts, want)
		}
	}
}
