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
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
)

// openAccount calls the application's Open RPC on the server.
func openAccount(ctx context.Context, t *testing.T, srv *httptest.Server) {
	t.Helper()
	client := urdrtestv1connect.NewAccountServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	if _, err := client.Open(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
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

// serve runs f.app.Serve until ctx ends, on a free address and with the
// options opts returns for another free address, the admin server's, and
// returns both addresses once the server answers, with the channel
// Serve's result arrives on. Another process can take freeAddr's port
// before Serve listens on it (mise run test runs several test binaries
// at once), so it tries other ports then.
func serve(ctx context.Context, t *testing.T, f *fixture, opts func(adminAddr string) []urdr.ServeOption) (addr, adminAddr string, served <-chan error) {
	t.Helper()
	for {
		addr, adminAddr := freeAddr(t), freeAddr(t)
		served := make(chan error, 1)
		go func() { served <- f.app.Serve(ctx, addr, opts(adminAddr)...) }()
		if answers(t, addr, served) {
			return addr, adminAddr, served
		}
	}
}

// answers waits until a server answers on addr, and reports false if
// Serve failed because an address was taken.
func answers(t *testing.T, addr string, served chan error) bool {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; {
		select {
		case err := <-served:
			if errors.Is(err, syscall.EADDRINUSE) {
				return false
			}
			t.Fatalf("Serve: %v", err)
		default:
		}
		res, err := http.Get("http://" + addr)
		if err == nil {
			_ = res.Body.Close()
			// What answered may be another process's server on the port,
			// before Serve failed to listen on it.
			select {
			case err := <-served:
				if errors.Is(err, syscall.EADDRINUSE) {
					return false
				}
				t.Fatalf("Serve: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			return true
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestServeServesUntilTheContextEnds(t *testing.T) {
	t.Parallel()
	j := &journal{}
	f := newFixture(t, urdr.WithExtensions(recording(j, "extension", nil)))
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, _, served := serve(ctx, t, f, func(string) []urdr.ServeOption {
		return []urdr.ServeOption{urdr.HTTP("/", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ok")
		}))}
	})

	res, err := http.Get("http://" + addr)
	if err != nil {
		t.Fatal(err)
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
	err := f.app.Serve(context.Background(), freeAddr(t))
	for errors.Is(err, syscall.EADDRINUSE) {
		err = f.app.Serve(context.Background(), freeAddr(t))
	}
	if !errors.Is(err, failed) {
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
	srv := httptest.NewServer(f.app.Handler(urdrtestv1connect.ServeAccountService(serveOpen(f.open)), urdr.Interceptors(count)))
	t.Cleanup(srv.Close)
	openAccount(ctx, t, srv)
	if calls.Load() != 1 {
		t.Errorf("the interceptor ran %d times, want 1", calls.Load())
	}
}

// TestSmallMessagesAreSentUncompressed watches as a client accepting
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
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	msg, err := proto.Marshal(urdrv1.WatchEventsRequest_builder{Latest: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	// The request in a Connect streaming envelope: no flags and its length.
	body := append(binary.BigEndian.AppendUint32([]byte{0}, uint32(len(msg))), msg...)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+urdrv1connect.AdminServiceWatchEventsProcedure, bytes.NewReader(body))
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

// endless is an application's service whose stream lasts as long as its client.
type endless struct {
	urdrv1connect.UnimplementedAdminServiceHandler
}

func (endless) WatchEvents(ctx context.Context, _ *urdrv1.WatchEventsRequest, stream urdrv1connect.AdminServiceWatchEventsServerStream) error {
	if err := stream.Send(&urdrv1.WatchEventsResponse{}); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func TestEndStreamsEndsTheStreamsServedAndRefusesNewOnes(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	end, stop := context.WithCancel(context.Background())
	defer stop()
	// The first never ends: each EndStreams ends the streams on its own.
	srv := httptest.NewServer(f.app.Handler(urdr.Service[urdrv1connect.AdminServiceHandler](urdrv1connect.RegisterAdminServiceHandler, endless{}),
		urdr.EndStreams(context.Background()), urdr.EndStreams(end)))
	t.Cleanup(srv.Close)
	adminSrv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts), urdr.EndStreams(end)))
	t.Cleanup(adminSrv.Close)
	client, adminClient := adminClientAt(srv.URL), adminClientAt(adminSrv.URL)

	streams := []urdrv1connect.AdminServiceWatchEventsClientStream{
		watch(t, client, &urdrv1.WatchEventsRequest{}), watch(t, adminClient, &urdrv1.WatchEventsRequest{}),
	}
	for _, stream := range streams {
		if _, err := stream.Receive(); err != nil {
			t.Fatal(err)
		}
	}

	stop()
	for i, stream := range streams {
		for {
			_, err := stream.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("stream %d ended with %v, want its end", i, err)
			}
		}
	}
	_, err := watch(t, client, &urdrv1.WatchEventsRequest{}).Receive()
	wantCode(t, err, connect.CodeUnavailable)
	if _, err := adminClient.GetStatus(ctx, &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("GetStatus after the end = %v, want an answer", err)
	}
}

func TestProceduresNamesTheRPCsHandlerServes(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	got := f.app.Procedures(
		urdrtestv1connect.ServeAccountService(serveOpen(f.open)),
		urdr.ServeReflection(),
		urdr.HTTP("/hook", http.NotFoundHandler()),
		urdr.AdminServer("127.0.0.1:0"),
	)
	want := []string{
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
		urdrtestv1connect.AccountServiceDepositProcedure,
		urdrtestv1connect.AccountServiceGetAccountProcedure,
		urdrtestv1connect.AccountServiceListAccountsProcedure,
		urdrtestv1connect.AccountServiceListLedgerProcedure,
		urdrtestv1connect.AccountServiceOpenProcedure,
		urdrtestv1connect.AccountServiceTransferProcedure,
		urdrtestv1connect.AccountServiceWithdrawProcedure,
	}
	if !slices.Equal(got, want) {
		t.Errorf("Procedures = %q, want %q", got, want)
	}
	if got := f.app.Procedures(); len(got) != 0 {
		t.Errorf("Procedures() = %q, want none", got)
	}
}

func TestEndStreamsPanicsOnANilContext(t *testing.T) {
	t.Parallel()
	defer func() {
		if msg, _ := recover().(string); !strings.Contains(msg, "nil context") {
			t.Errorf("panic %q, want one about the nil context", msg)
		}
	}()
	//nolint:staticcheck // the nil context is the misuse tested
	urdr.EndStreams(nil)
}
