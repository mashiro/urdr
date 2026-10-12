package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func eventClient(t *testing.T, f *fixture) urdrv1connect.EventServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	server := connect.NewServer()
	urdrv1connect.RegisterEventServiceHandler(server, urdr.NewEventService(f.app, f.accounts))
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
		events = append(events, msg.GetEvent())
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
