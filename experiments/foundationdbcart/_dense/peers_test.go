package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGatewayPeers(t *testing.T) {
	var calls atomic.Int32
	peer := func(code int) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			b, _ := io.ReadAll(r.Body)
			if r.Host != r.Context().Value(http.LocalAddrContextKey).(net.Addr).String() || r.URL.RequestURI() != "/rpc?q=a" || r.Header.Get("traceparent") != "trace" || string(b) != "body" {
				t.Error("request changed")
			}
			w.WriteHeader(code)
		}))
		t.Cleanup(s.Close)
		return s
	}
	a, b := peer(503), peer(204)
	rt := newPeers([]string{a.URL, b.URL})
	call := func(ctx context.Context, want int) {
		req, _ := http.NewRequestWithContext(ctx, "POST", a.URL+"/rpc?q=a", strings.NewReader("body"))
		req.Header.Set("traceparent", "trace")
		res, err := rt.RoundTrip(req)
		if req.URL.String() != a.URL+"/rpc?q=a" {
			t.Fatal("mutated URL")
		}
		if err != nil {
			if want != 0 {
				t.Fatal(err)
			}
			return
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("want %d got %d", want, res.StatusCode)
		}
	}
	ctx := t.Context()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	call(cancelled, 0)
	call(ctx, 503)
	call(ctx, 204)
	call(ctx, 503)
	b.Close()
	call(ctx, 0)
	if calls.Load() != 3 {
		t.Fatal("retried failed operation")
	}
	call(ctx, 503)
	call(ctx, 503)
	a.Close()
	call(ctx, 0)
	call(ctx, 0)
}

func TestGatewayPeersRecover(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	rt := newPeers([]string{srv.URL, srv.URL})
	now := time.Now()
	rt.now = func() time.Time { return now }
	call := func() error {
		req, _ := http.NewRequestWithContext(t.Context(), "POST", srv.URL+"/rpc", nil)
		res, err := rt.RoundTrip(req)
		if res != nil {
			res.Body.Close()
		}
		return err
	}
	for range 3 {
		if call() == nil {
			t.Fatal("expected failed gateway")
		}
	}
	if calls.Load() != 2 {
		t.Fatal("retried inside cooldown")
	}
	now = now.Add(time.Second)
	if err := call(); err != nil || calls.Load() != 3 {
		t.Fatal("gateway did not recover", err)
	}
}
