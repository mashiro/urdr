package urdr_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// awaitServing waits until something answers HTTP on the address.
func awaitServing(t *testing.T, addr string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; {
		res, err := http.Get("http://" + addr)
		if err == nil {
			_ = res.Body.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func adminClientAt(url string) urdrv1connect.AdminServiceClient {
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, url)))
}

func TestServeServesAdminServiceOnTheAdminAddressAlone(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, adminAddr, served := serve(ctx, t, f, func(adminAddr string) []urdr.ServeOption {
		return []urdr.ServeOption{urdr.AdminServer(adminAddr, urdr.AdminStreams(f.accounts))}
	})
	awaitServing(t, adminAddr)

	if _, err := adminClientAt("http://"+adminAddr).GetStatus(awaitCtx(t), &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("GetStatus on the admin address: %v", err)
	}
	_, err := adminClientAt("http://"+addr).GetStatus(awaitCtx(t), &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodeUnimplemented)

	cancel()
	// Within the 10 seconds Serve gives the servers: a connection that has
	// sent no request yet (one the client's transport dialed and did not
	// use) holds up net/http's Shutdown for 5.
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("Serve: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Serve did not return after the context ended")
	}
}

func TestAdminServerRunsTheExtensionsInterceptorsAndItsOwn(t *testing.T) {
	t.Parallel()
	j := &journal{}
	f := newFixture(t, urdr.WithExtensions(func(x *urdr.Extender) { x.Interceptors(j.interceptor("extension")) }))
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, adminAddr, served := serve(ctx, t, f, func(adminAddr string) []urdr.ServeOption {
		return []urdr.ServeOption{urdr.Interceptors(j.interceptor("public")),
			urdr.AdminServer(adminAddr, urdr.Interceptors(j.interceptor("admin")))}
	})
	defer func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}()
	awaitServing(t, adminAddr)

	if _, err := adminClientAt("http://"+adminAddr).GetStatus(awaitCtx(t), &urdrv1.GetStatusRequest{}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"extension", "admin"}; !slices.Equal(j.list(), want) {
		t.Errorf("interceptors ran as %v, want %v", j.list(), want)
	}
}

func TestServeReturnsBeforeStartingWhenTheAdminAddressIsTaken(t *testing.T) {
	t.Parallel()
	j := &journal{}
	f := newFixture(t, urdr.WithExtensions(recording(j, "extension", nil)))
	f.migrate(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	if err := f.app.Serve(context.Background(), freeAddr(t), urdr.AdminServer(l.Addr().String())); err == nil {
		t.Error("Serve with a taken admin address returned nil")
	}
	if len(j.list()) != 0 {
		t.Errorf("journal = %v, want the extensions never started", j.list())
	}
}

func TestAdminServiceReadsNoStreamWithoutAdminStreams(t *testing.T) {
	accountApps(t, testAdminServiceReadsNoStreamWithoutAdminStreams)
}

func testAdminServiceReadsNoStreamWithoutAdminStreams(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)
	last := deposits(t, f, 1)
	_, err := client.ReadStream(awaitCtx(t), urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "1"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	_, err = client.GetEvent(awaitCtx(t), urdrv1.GetEventRequest_builder{EventKey: last.Token}.Build())
	wantCode(t, err, connect.CodeNotFound)
}

// App.Streams names every stream type of the application, for an admin
// server that may read them all.
func TestAdminServiceReadsEveryStreamOfTheApp(t *testing.T) {
	accountApps(t, testAdminServiceReadsEveryStreamOfTheApp)
}

func testAdminServiceReadsEveryStreamOfTheApp(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	if got := f.app.Streams(); len(got) == 0 {
		t.Fatal("the app names no stream")
	}
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.app.Streams()...)))
	t.Cleanup(srv.Close)
	deposits(t, f, 1)
	res, err := adminClientAt(srv.URL).ReadStream(awaitCtx(t), urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "1"}.Build())
	if err != nil || len(res.GetEvents()) != 1 {
		t.Fatalf("ReadStream = %v, %v; want the deposit", res, err)
	}
}

func TestAdminServerMisusePanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	// Serve is given a context that has ended, so that it returns at once
	// if it does not panic.
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for name, tc := range map[string]struct {
		call func()
		want string
	}{
		"without an address": {func() { urdr.AdminServer("") }, "without an address"},
		"twice in Serve": {func() {
			_ = f.app.Serve(ended, "127.0.0.1:0", urdr.AdminServer("127.0.0.1:0"), urdr.AdminServer("127.0.0.1:0"))
		}, "given twice"},
		"twice in Handler": {func() {
			f.app.Handler(urdr.AdminServer("127.0.0.1:0"), urdr.AdminServer("127.0.0.1:0"))
		}, "given twice"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if msg, _ := recover().(string); !strings.Contains(msg, tc.want) {
					t.Errorf("panic %q, want one saying %q", msg, tc.want)
				}
			}()
			tc.call()
		})
	}
}

// hostTransport sends every request for host.
type hostTransport struct {
	host string
	next http.RoundTripper
}

func (h hostTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Host = h.host
	return h.next.RoundTrip(r)
}

func TestAdminHandlerRefusesAnotherHostOverGRPC(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewUnstartedServer(f.app.AdminHandler())
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	client := &http.Client{Transport: hostTransport{"attacker.example", srv.Client().Transport}}
	admin := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(client, srv.URL, connecthttp.WithGRPC())))
	_, err := admin.GetStatus(awaitCtx(t), &urdrv1.GetStatusRequest{})
	wantCode(t, err, connect.CodePermissionDenied)
	// The gRPC error, not a 403 the client turns into PermissionDenied.
	if !strings.Contains(err.Error(), "AllowHosts") {
		t.Errorf("GetStatus: %v, want the admin server's own refusal", err)
	}
}

func TestAdminHandlerAnswersOnlyTheHostsItAllows(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	h := f.app.AdminHandler(urdr.AllowHosts("admin.internal"), urdr.HTTP("GET /page", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	for host, want := range map[string]bool{
		"127.0.0.1:19090":     true,
		"[::1]:9090":          true,
		"[::1]":               true,
		"10.0.0.7":            true,
		"localhost:19090":     true,
		"LOCALHOST":           true,
		"admin.internal:9090": true,
		"Admin.Internal":      true,
		"attacker.example":    false,
		"localhost.attacker":  false,
	} {
		t.Run(host, func(t *testing.T) {
			// A Connect unary call, by hand, to set its Host.
			rpc, err := http.NewRequest(http.MethodPost, srv.URL+"/urdr.v1.AdminService/GetStatus", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			rpc.Host = host
			rpc.Header.Set("Content-Type", "application/json")
			res, err := srv.Client().Do(rpc)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if want && res.StatusCode != http.StatusOK {
				t.Errorf("GetStatus: %d %s", res.StatusCode, body)
			}
			if !want && !strings.Contains(string(body), `"code":"permission_denied"`) {
				t.Errorf("GetStatus: %d %s, want permission_denied", res.StatusCode, body)
			}

			page, err := http.NewRequest(http.MethodGet, srv.URL+"/page", nil)
			if err != nil {
				t.Fatal(err)
			}
			page.Host = host
			res, err = srv.Client().Do(page)
			if err != nil {
				t.Fatal(err)
			}
			_ = res.Body.Close()
			if wantStatus := map[bool]int{true: http.StatusOK, false: http.StatusForbidden}[want]; res.StatusCode != wantStatus {
				t.Errorf("GET /page: %d, want %d", res.StatusCode, wantStatus)
			}
		})
	}
}

func TestAdminServiceRefusesAFormPost(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.AdminHandler())
	t.Cleanup(srv.Close)
	res, err := http.Post(srv.URL+"/urdr.v1.AdminService/PauseReactor", "application/x-www-form-urlencoded", strings.NewReader("name=balances"))
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("a form POST got %d, want %d", res.StatusCode, http.StatusUnsupportedMediaType)
	}
}
