package admin_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// migrated returns a store on a migrated PostgreSQL database, as an
// application leaves it.
func migrated(t *testing.T) urdr.Cell {
	t.Helper()
	c, err := postgres.NewCell(t.Context(), postgrestest.Pool(t), []string{"account"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c
}

// freeAddr returns a loopback address nothing listens on.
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

// serve runs admin.Serve at a free loopback address until the returned
// function is called, which returns what Serve returned, and waits until
// it accepts connections. Another process can take freeAddr's port
// before Serve listens on it (mise run test runs several test binaries
// at once), so it tries other ports then.
func serve(t *testing.T, s urdr.Cell, opts ...admin.Option) (addr string, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	for {
		addr = freeAddr(t)
		served := make(chan error, 1)
		go func() { served <- admin.Serve(ctx, addr, s, opts...) }()
		if accepts(t, addr, served) {
			return addr, func() error {
				cancel()
				return <-served
			}
		}
	}
}

// accepts waits until something accepts connections at addr, and reports
// false if Serve failed because the address was taken.
func accepts(t *testing.T, addr string, served chan error) bool {
	t.Helper()
	failed := func(err error) bool {
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("Serve returned %v before serving", err)
		}
		return false
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		c, err := net.Dial("tcp", addr)
		if err == nil {
			_ = c.Close()
			// What accepted may be another process's listener on the
			// port, before Serve failed to listen on it.
			select {
			case err := <-served:
				return failed(err)
			case <-time.After(50 * time.Millisecond):
			}
			return true
		}
		select {
		case err := <-served:
			return failed(err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("Serve does not accept connections at %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestServeServesUntilTheContextEnds(t *testing.T) {
	t.Parallel()
	addr, stop := serve(t, migrated(t), admin.WithActor("ops"))
	url := "http://" + addr

	if res, index := get(t, url+"/"); res.StatusCode != http.StatusOK || !strings.Contains(index, `<meta name="urdr-mode" content="standalone" />`) {
		t.Errorf("console: %s", res.Status)
	}

	// Unencrypted HTTP/2 (prior knowledge), as gRPC clients speak it.
	var h2c http.Protocols
	h2c.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: &http.Transport{Protocols: &h2c}}
	t.Cleanup(client.CloseIdleConnections)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+urdrv1connect.AdminServiceGetStatusProcedure, strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || res.ProtoMajor != 2 {
		t.Errorf("GetStatus over h2c: %s %s", res.Proto, res.Status)
	}

	// A watch in flight ends with ctx, rather than holding the shutdown up
	// for its 10 seconds.
	admins := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(http.DefaultClient, url)))
	watch, err := admins.WatchEvents(t.Context(), &urdrv1.WatchEventsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = watch.Close() })
	if _, err := watch.Receive(); err != nil {
		t.Fatalf("the watch's checkpoint: %v", err)
	}
	start := time.Now()
	if err := stop(); err != nil {
		t.Errorf("Serve = %v, want nil", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Serve returned %s after ctx ended, held up by the watch", d)
	}
	if res, err := watch.Receive(); err == nil {
		t.Errorf("the watch goes on after Serve returned: %v", res)
	}
	if c, err := net.Dial("tcp", addr); err == nil {
		_ = c.Close()
		t.Error("Serve still accepts connections after it returned")
	}
}

func TestServeAnswersOnlyTheHostsNamedAtAnAddressOthersReach(t *testing.T) {
	t.Parallel()
	s := migrated(t)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for _, addr := range []string{":0", "0.0.0.0:0", "[::]:0", "192.0.2.1:0", "example.com:0"} {
		if err := admin.Serve(ended, addr, s); err == nil || !strings.Contains(err.Error(), "not a loopback address") {
			t.Errorf("Serve at %s = %v, want an error naming WithOnlyHosts", addr, err)
		}
		if err := admin.Serve(ended, addr, s, admin.WithHosts("admin.internal")); err == nil || !strings.Contains(err.Error(), "not a loopback address") {
			t.Errorf("Serve at %s WithHosts = %v, want an error naming WithOnlyHosts", addr, err)
		}
	}
	for _, addr := range []string{"127.0.0.1:0", "localhost:0"} {
		if err := admin.Serve(ended, addr, s); err != nil {
			t.Errorf("Serve at %s = %v, want nil", addr, err)
		}
	}

	addr, _ := serve(t, s, admin.WithOnlyHosts("admin.internal"))
	for host, want := range map[string]int{"admin.internal": http.StatusOK, "localhost": http.StatusForbidden, "127.0.0.1": http.StatusForbidden} {
		if res, _ := get(t, "http://"+addr+"/", "Host", host); res.StatusCode != want {
			t.Errorf("Host %s: %s, want %d", host, res.Status, want)
		}
	}
}

func TestServeReturnsTheErrorOfAnAddressInUse(t *testing.T) {
	t.Parallel()
	addr, _ := serve(t, migrated(t))
	err := admin.Serve(t.Context(), addr, migrated(t))
	var op *net.OpError
	if !errors.As(err, &op) {
		t.Errorf("Serve at an address in use = %v, want a *net.OpError", err)
	}
}
