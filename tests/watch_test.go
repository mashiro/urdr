package urdr_test

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/logcursor"
)

// deposited deposits each amount into account 1 and returns the event keys
// (consistency tokens) of the events.
func deposited(t *testing.T, f *fixture, amounts ...int64) []string {
	t.Helper()
	var keys []string
	for _, amount := range amounts {
		keys = append(keys, deposits(t, f, amount).Token)
	}
	return keys
}

// watch starts a watch, ended with the test.
func watch(t *testing.T, client urdrv1connect.AdminServiceClient, req *urdrv1.WatchEventsRequest) urdrv1connect.AdminServiceWatchEventsClientStream {
	t.Helper()
	ctx, cancel := context.WithCancel(awaitCtx(t))
	t.Cleanup(cancel)
	stream, err := client.WatchEvents(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

// wantWatched receives the events at the event keys, skipping checkpoints,
// returning the last event and its cursor.
func wantWatched(t *testing.T, stream urdrv1connect.AdminServiceWatchEventsClientStream, keys ...string) (*urdrv1.AdminEvent, string) {
	t.Helper()
	var e *urdrv1.AdminEvent
	var cur string
	for _, want := range keys {
		for {
			res, err := stream.Receive()
			if err != nil {
				t.Fatal(err)
			}
			e = res.GetEvent()
			cur = res.GetCursor()
			if e != nil && e.GetEvent().GetEventKey() == want {
				break
			}
		}
	}
	return e, cur
}

// wantCheckpoint receives a checkpoint, the watch beginning.
func wantCheckpoint(t *testing.T, stream urdrv1connect.AdminServiceWatchEventsClientStream) string {
	t.Helper()
	res, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if res.HasEvent() {
		t.Fatalf("got %v, want a checkpoint", res)
	}
	return res.GetCursor()
}

func TestWatchEventsSendsTheLatestEventsThenEachNewOne(t *testing.T) {
	accountApps(t, testWatchEventsSendsTheLatestEventsThenEachNewOne)
}

func testWatchEventsSendsTheLatestEventsThenEachNewOne(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	run(t, f.app)
	p := deposited(t, f, 1, 2, 3)
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)

	f.readable(t, 3)
	stream := watch(t, client, urdrv1.WatchEventsRequest_builder{Latest: 2, StreamTypes: []string{"account"}}.Build())
	res, err := stream.Receive()
	if err != nil {
		t.Fatal(err)
	}
	if got := res.GetEvent().GetEvent().GetEventKey(); got != p[1] {
		t.Errorf("the first of the latest 2 is at %s, want %s", got, p[1])
	}
	_, cur2 := wantWatched(t, stream, p[2])
	p = append(p, deposited(t, f, 4)...)
	e, _ := wantWatched(t, stream, p[3])
	wantJSONText(t, e.GetJson(), `{"deposited": {"amount": "4"}}`)

	// A watch picks up after the cursor it was last sent.
	again := watch(t, client, urdrv1.WatchEventsRequest_builder{Cursor: cur2}.Build())
	if got := wantCheckpoint(t, again); got != cur2 {
		t.Errorf("the watch began after %q, want %q", got, cur2)
	}
	if e, _ := wantWatched(t, again, p[3]); e.GetEvent().GetEventKey() != p[3] {
		t.Errorf("picked up at %v, want the event at %s", e, p[3])
	}

	// Without latest, it sends none of the events before it began.
	bare := watch(t, client, &urdrv1.WatchEventsRequest{})
	wantCheckpoint(t, bare)
	p = append(p, deposited(t, f, 5)...)
	wantWatched(t, bare, p[4])
}

func TestWatchEventsSendsOnlyTheStreamTypesItCanRead(t *testing.T) {
	accountApps(t, testWatchEventsSendsOnlyTheStreamTypesItCanRead)
}

func testWatchEventsSendsOnlyTheStreamTypesItCanRead(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	run(t, f.app)
	deposited(t, f, 1, 2)
	srv := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)

	stream := watch(t, client, urdrv1.WatchEventsRequest_builder{Latest: 5}.Build())
	wantCheckpoint(t, stream)

	for _, req := range []*urdrv1.WatchEventsRequest{
		urdrv1.WatchEventsRequest_builder{StreamTypes: []string{"account"}}.Build(),
		urdrv1.WatchEventsRequest_builder{Latest: 1001}.Build(),
		urdrv1.WatchEventsRequest_builder{Cursor: logcursor.Cursor{0: 100}.Encode()}.Build(),
	} {
		_, err := watch(t, adminClientAt(srv.URL), req).Receive()
		want := connect.CodeInvalidArgument
		if len(req.GetStreamTypes()) > 0 {
			want = connect.CodeNotFound
		}
		wantCode(t, err, want)
	}
}

func TestStandaloneWatchesTheEventsOtherProcessesAppend(t *testing.T) {
	t.Parallel()
	f := newCellFixture(t)
	f.migrate(t)
	run(t, f.app)
	client := standaloneClient(t, f)
	awaitRecorded(t, client)
	p := deposited(t, f, 1)

	stream := watch(t, client, urdrv1.WatchEventsRequest_builder{Latest: 1}.Build())
	wantWatched(t, stream, p[0])
	p = append(p, deposited(t, f, 2)...)
	e, _ := wantWatched(t, stream, p[1])
	wantJSONText(t, e.GetJson(), `{"deposited": {"amount": "2"}}`)
}

func TestServeEndsTheWatchesWhenItStops(t *testing.T) {
	accountApps(t, testServeEndsTheWatchesWhenItStops)
}

func testServeEndsTheWatchesWhenItStops(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, adminAddr, served := serve(ctx, t, f, func(adminAddr string) []urdr.ServeOption {
		return []urdr.ServeOption{urdr.AdminServer(adminAddr, urdr.AdminStreams(f.accounts))}
	})
	awaitServing(t, adminAddr)
	stream := watch(t, adminClientAt("http://"+adminAddr), &urdrv1.WatchEventsRequest{})
	wantCheckpoint(t, stream)

	cancel()
	start := time.Now()
	if _, err := stream.Receive(); !errors.Is(err, io.EOF) {
		t.Errorf("the watch ended with %v, want io.EOF", err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("Serve: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Serve did not return after the context ended")
	}
	// Serve gives the requests in flight 10 seconds.
	if took := time.Since(start); took > 8*time.Second {
		t.Errorf("Serve took %s to stop with a watch open", took)
	}
}
