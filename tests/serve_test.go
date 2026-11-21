package urdr_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// subscribePastTheEnd calls EventService.Subscribe on the server after a
// position that does not exist, which the service refuses once the
// interceptors have run.
func subscribePastTheEnd(ctx context.Context, t *testing.T, srv *httptest.Server) {
	t.Helper()
	client := urdrv1connect.NewEventServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	stream, err := client.Subscribe(ctx, urdrv1.SubscribeRequest_builder{After: 99}.Build())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	_, err = stream.Receive()
	wantCode(t, err, connect.CodeInvalidArgument)
}

// freeAddr returns a local address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func TestServeServesUntilTheContextEnds(t *testing.T) {
	t.Parallel()
	j := &journal{}
	f := newFixture(t, urdr.WithExtensions(recording(j, "extension", nil)))
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr := freeAddr(t)
	served := make(chan error, 1)
	go func() {
		served <- f.app.Serve(ctx, addr, urdr.HTTP("/", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ok")
		})))
	}()

	var res *http.Response
	for deadline := time.Now().Add(5 * time.Second); ; {
		var err error
		if res, err = http.Get("http://" + addr); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if string(body) != "ok" {
		t.Errorf("body = %q", body)
	}

	cancel()
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after the context ended")
	}
	if want := []string{"start extension", "stop extension"}; !slices.Equal(j.list(), want) {
		t.Errorf("journal = %v, want %v", j.list(), want)
	}
}

func TestServeReturnsWhenAnExtensionFailsToStart(t *testing.T) {
	t.Parallel()
	failed := errors.New("no collector")
	f := newFixture(t, urdr.WithExtensions(recording(&journal{}, "extension", failed)))
	if err := f.app.Serve(context.Background(), freeAddr(t)); !errors.Is(err, failed) {
		t.Errorf("Serve = %v, want %v", err, failed)
	}
}

func TestServeReturnsWhenTheAddressIsTaken(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	if err := f.app.Serve(context.Background(), l.Addr().String()); err == nil {
		t.Error("Serve on a taken address returned nil")
	}
}

func TestHandlerServesTheServicesThroughTheInterceptors(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	var calls atomic.Int32
	count := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			calls.Add(1)
			return next(ctx, spec, stream)
		}
	}
	srv := httptest.NewServer(f.app.Handler(urdr.ServeEvents(f.accounts), urdr.Interceptors(count)))
	t.Cleanup(srv.Close)
	subscribePastTheEnd(ctx, t, srv)
	if calls.Load() != 1 {
		t.Errorf("the interceptor ran %d times, want 1", calls.Load())
	}
}

// TestSmallMessagesAreSentUncompressed subscribes as a client accepting
// gzip and reads the first message's envelope: an event is small enough
// to go uncompressed.
func TestSmallMessagesAreSentUncompressed(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(f.app.Handler(urdr.ServeEvents(f.accounts)))
	t.Cleanup(srv.Close)
	// An empty SubscribeRequest in a Connect streaming envelope: no flags
	// and a length of 0.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/"+urdrv1connect.EventServiceName+"/Subscribe",
		bytes.NewReader(make([]byte, 5)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/connect+proto")
	req.Header.Set("Connect-Accept-Encoding", "gzip")
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d", res.StatusCode)
	}
	header := make([]byte, 5)
	if _, err := io.ReadFull(res.Body, header); err != nil {
		t.Fatal(err)
	}
	if header[0]&1 != 0 {
		t.Errorf("the event was sent compressed (envelope flags %#x, %d bytes)", header[0], binary.BigEndian.Uint32(header[1:]))
	}
}
