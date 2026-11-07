package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newFixture(t)
	f.migrate(t)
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

	if got[0].GetPosition() != first.Position || got[1].GetPosition() != second.Position {
		t.Fatalf("positions = %d, %d; want %d, %d", got[0].GetPosition(), got[1].GetPosition(), first.Position, second.Position)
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)

	var positions []uint64
	for _, amount := range []int64{1, 2, 3} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		positions = append(positions, res.Position)
	}
	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{After: positions[0]}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	got := receive(t, stream, 2)
	if got[0].GetPosition() != positions[1] || got[1].GetPosition() != positions[2] {
		t.Errorf("positions = %d, %d; want %d, %d", got[0].GetPosition(), got[1].GetPosition(), positions[1], positions[2])
	}
}

func TestSubscriptionAfterAnUnknownPositionIsRefused(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)

	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{After: 99}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	_, err = stream.Receive()
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestASubscriptionSendsOnlyTheEventsAskedFor(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := eventClient(t, f)

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// Enough left out in a row for a checkpoint.
	var last uint64
	for range 100 {
		res, err := f.withdraw.Execute(ctx, withdrawReq("1", 0))
		if err != nil {
			t.Fatal(err)
		}
		last = res.Position
	}
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{
		StreamTypes: []string{"account"}, Events: []string{"account.opened", "account.deposited"}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var got []*urdrv1.SubscribeResponse
	for len(got) < 3 {
		msg, err := stream.Receive()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, msg)
	}
	if got[0].GetEvent().GetVersion() != 1 || got[1].GetCheckpoint() != last || got[2].GetEvent().GetPosition() != deposited.Position {
		t.Errorf("got %v; want the opening, a checkpoint at %d, and the deposit", got, last)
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

// memoryCheckpoint keeps a subscriber's place in memory.
type memoryCheckpoint struct{ position atomic.Uint64 }

func (c *memoryCheckpoint) Load(context.Context) (uint64, error) { return c.position.Load(), nil }
func (c *memoryCheckpoint) Save(_ context.Context, p uint64) error {
	c.position.Store(p)
	return nil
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
	eventually(t, "the subscriber reaches the last deposit", func() bool { return cp.position.Load() == last.Position })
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
	if err := f.accounts.Delete(ctx, "1"); err != nil {
		t.Fatal(err)
	}
	kept, err := f.deposit.Execute(ctx, depositReq("2", 1))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{After: gone.Position}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if got := receive(t, stream, 1); got[0].GetPosition() != kept.Position {
		t.Errorf("got %v, want the event after the deleted one", got)
	}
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
	f.accounts.Upcast(depositsInCents)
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
	var last uint64
	for range 100 {
		res, err := f.withdraw.Execute(ctx, withdrawReq("1", 0))
		if err != nil {
			t.Fatal(err)
		}
		last = res.Position
	}
	withdrawn, err := f.withdraw.Execute(ctx, withdrawReq("1", 2))
	if err != nil {
		t.Fatal(err)
	}

	stream, err := client.Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var got []*urdrv1.SubscribeResponse
	for len(got) < 4 {
		msg, err := stream.Receive()
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, msg)
	}
	opening := testv1.PublicAccountEvent_builder{Opened: &testv1.AccountOpened{}}.Build()
	change := func(cents int64) *testv1.PublicAccountEvent {
		return testv1.PublicAccountEvent_builder{BalanceChanged: testv1.BalanceChanged_builder{Cents: cents}.Build()}.Build()
	}
	want := []struct {
		position, version uint64
		event             *testv1.PublicAccountEvent // nil for a checkpoint
	}{
		{opened.Position, 1, opening},
		{deposited.Position, 2, change(500)},
		{last, 0, nil},
		{withdrawn.Position, withdrawn.Version, change(-200)},
	}
	for i, msg := range got {
		w := want[i]
		if w.event == nil {
			if msg.GetCheckpoint() != w.position || msg.HasEvent() {
				t.Errorf("sent %d = %v, want a checkpoint at %d", i, msg, w.position)
			}
			continue
		}
		e := msg.GetEvent()
		event, err := subscriber.Decode[*testv1.PublicAccountEvent](e)
		if err != nil {
			t.Fatalf("sent %d = %v: %v", i, msg, err)
		}
		if e.GetEvent().GetTypeUrl() != "type.googleapis.com/urdrtest.v1.PublicAccountEvent" || e.GetStreamType() != "account" || e.GetStreamId() != "1" ||
			e.GetPosition() != w.position || e.GetVersion() != w.version || !proto.Equal(event, w.event) {
			t.Errorf("sent %d = %v, want %v at position %d, version %d", i, e, w.event, w.position, w.version)
		}
	}

	// Subscribers ask for the translation's cases, not the stream type's.
	stream, err = client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Events: []string{"account.balance_changed"}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if got := receive(t, stream, 1); got[0].GetPosition() != deposited.Position {
		t.Errorf("got %v, want the deposit first", got)
	}
	stream, err = client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{Events: []string{"account.deposited"}}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	_, err = stream.Receive()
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
			t.Errorf("metadata = %v, want the correlation id and the run (event at %d)", m, deposited.Position)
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
