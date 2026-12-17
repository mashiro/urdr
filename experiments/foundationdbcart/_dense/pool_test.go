//go:build densesystem

package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWriterPool(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("ROLE", "writer")
	t.Setenv("FDB_WRITER_POOL", "0")
	const url = "http://127.0.0.1:8401"
	if _, c := capacityClient(url); c != nil {
		t.Fatal("default transport changed")
	}
	t.Setenv("FDB_WRITER_POOL", "1")
	_, c := capacityClient(url)
	if c == nil {
		t.Fatal("writer pool disabled")
	}
	tr, ok := c.Transport.(*http.Transport)
	if !ok || tr == http.DefaultTransport || tr.MaxIdleConnsPerHost != 64 {
		t.Fatal("expected private writer pool")
	}
	baseline := burstConnections(t, "0")
	pooled := burstConnections(t, "1")
	t.Logf("128 requests, default %d opens, pooled %d", baseline, pooled)
	if pooled != 16 || baseline <= pooled {
		t.Fatal("writer pool failed to reuse idle connections")
	}
	t.Setenv("ROLE", "subscriber")
	if _, c := capacityClient(url); c != nil {
		t.Fatal("subscriber transport changed")
	}
}

// burstConnections forces sixteen concurrent HTTP/1 requests, then idles
// every connection before the next wave. This isolates reuse from FDB.
func burstConnections(t *testing.T, pool string) int32 {
	t.Helper()
	t.Setenv("FDB_WRITER_POOL", pool)
	var opens atomic.Int32
	arrived := make(chan struct{}, 16)
	release := make(chan struct{}, 16)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opens.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	_, client := capacityClient(server.URL)
	if client == nil {
		client = http.DefaultClient
	}
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range 8 {
		var done sync.WaitGroup
		for range 16 {
			done.Go(func() {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, nil)
				if err != nil {
					t.Error(err)
					return
				}
				res, err := client.Do(req)
				if err != nil {
					t.Error(err)
					return
				}
				res.Body.Close()
			})
		}
		for range 16 {
			select {
			case <-arrived:
			case <-ctx.Done():
				done.Wait()
				t.Fatal(ctx.Err())
			}
		}
		for range 16 {
			release <- struct{}{}
		}
		done.Wait()
	}
	return opens.Load()
}

func TestWriterLimit(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("ROLE", "writer")
	t.Setenv("FDB_WRITER_POOL", "1")
	for _, tc := range []struct {
		flag string
		want int
	}{{"0", 0}, {"1", 32}} {
		t.Setenv("FDB_WRITER_LIMIT", tc.flag)
		_, c := capacityClient("http://127.0.0.1:8401")
		tr := c.Transport.(*http.Transport)
		if tr.MaxConnsPerHost != tc.want || tr.MaxIdleConnsPerHost != 64 {
			t.Fatalf("limit %s, got %d active, %d idle", tc.flag, tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost)
		}
	}
	t.Setenv("ROLE", "subscriber")
	if _, c := capacityClient("http://127.0.0.1:8401"); c != nil {
		t.Fatal("subscriber unexpectedly limited")
	}
}

func TestWriterReuse(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("ROLE", "writer")
	t.Setenv("FDB_WRITER_POOL", "1")
	t.Setenv("FDB_REUSE", "1")
	_, c := capacityClient("http://127.0.0.1:8401")
	tr := c.Transport.(*http.Transport)
	if tr.MaxIdleConnsPerHost != 256 || tr.MaxIdleConns != 256 || tr.MaxConnsPerHost != 0 {
		t.Fatal("unexpected writer reuse limits")
	}
}

func TestHybridPeerPool(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("ROLE", "writer")
	t.Setenv("FDB_REUSE", "1")
	t.Setenv("FDB_WRITER_POOL", "1")
	const hosts = "http://127.0.0.1:8401,http://127.0.0.1:8402"
	_, c := capacityClient(hosts)
	p := c.Transport.(*peers)
	tr := p.transport.(*http.Transport)
	if tr == http.DefaultTransport || tr.MaxIdleConnsPerHost != 256 || tr.MaxIdleConns != 256 || len(p.hosts) != 2 {
		t.Fatal("peer writer ignored connection pool")
	}
	t.Setenv("FDB_WRITER_POOL", "0")
	_, c = capacityClient(hosts)
	if c.Transport.(*peers).transport != http.DefaultTransport {
		t.Fatal("default peer transport changed")
	}
}
