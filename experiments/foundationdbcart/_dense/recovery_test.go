package main

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type gatewayCall func(*http.Request) (*http.Response, error)

func (f gatewayCall) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func subscriberPeers(t *testing.T) (*peers, http.RoundTripper) {
	t.Helper()
	t.Setenv("ROLE", "subscriber")
	t.Setenv("FDB_SAMPLE", "0")
	t.Setenv("FDB_PULL_GATE", "1")
	t.Setenv("OTEL_SDK_DISABLED", "true")
	_, c := capacityClient("http://slow,http://healthy")
	return c.Transport.(*pullGate).next.(*peers), c.Transport
}

func gatewayRequest(ctx context.Context, rt http.RoundTripper, path string) error {
	req, _ := http.NewRequestWithContext(ctx, "POST", "http://slow"+path, nil)
	res, e := rt.RoundTrip(req)
	if res != nil {
		res.Body.Close()
	}
	return e
}

func TestGatewayPeersRepeatedTimeout(t *testing.T) {
	p, rt := subscriberPeers(t)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts, healthy := 0, 0
		var checks atomic.Int32
		p.transport = gatewayCall(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "slow" {
				if r.Method == http.MethodGet {
					if r.URL.Path != "/readyz" || r.Body != nil || len(r.Header) != 0 {
						t.Errorf("unexpected probe %v", r)
					}
					checks.Add(1)
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				attempts++
				time.Sleep(time.Second)
				return nil, context.DeadlineExceeded
			}
			healthy++
			return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
		})
		lost := 0
		for time.Since(start) < time.Minute {
			if gatewayRequest(t.Context(), rt, urdrv1connect.ClusterServicePullProcedure) != nil {
				lost++
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Log("attempts", attempts, "healthy", healthy, "lost replies", lost)
		t.Log("checks", checks.Load())
		if attempts != 1 || checks.Load() != 8 || lost != attempts || healthy < 11000 {
			t.Fatal("repeated failure occupied the shared Pull slot")
		}
	})
}

func TestGatewayPeersRecoveryProbe(t *testing.T) {
	p, rt := subscriberPeers(t)
	synctest.Test(t, func(t *testing.T) {
		const ack = urdrv1connect.ClusterServiceAckProcedure
		var hit, checks atomic.Int32
		release := make(chan struct{})
		p.transport = gatewayCall(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "slow" {
				if r.Method == http.MethodGet {
					switch checks.Add(1) {
					case 1:
						<-release
						return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
					}
				} else {
					switch hit.Add(1) {
					case 1, 3, 5:
						return nil, context.DeadlineExceeded
					case 2:
						<-r.Context().Done()
						return nil, r.Context().Err()
					}
				}
			}
			return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
		})
		pair := func() {
			for range 2 {
				_ = gatewayRequest(t.Context(), rt, ack)
			}
			synctest.Wait()
		}
		pair()
		time.Sleep(time.Second)
		pair()
		pair()
		if hit.Load() != 1 || checks.Load() != 1 {
			t.Fatal("overlapping probes or RPC on a suspended gateway")
		}
		close(release)
		synctest.Wait()
		time.Sleep(time.Second)
		pair()
		if hit.Load() != 1 || checks.Load() != 1 {
			t.Fatal("503 cleared the cooldown")
		}
		time.Sleep(time.Second)
		pair()
		if checks.Load() != 2 || hit.Load() != 1 {
			t.Fatal("missing readiness check")
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- gatewayRequest(ctx, rt, ack) }()
		synctest.Wait()
		pair()
		if hit.Load() != 2 {
			t.Error("concurrent ACK also attempted the recovering peer")
		}
		cancel()
		if !errors.Is(<-done, context.Canceled) {
			t.Fatal("probe was not cancelled")
		}
		pair()
		if hit.Load() != 3 {
			t.Fatal("cancelled probe blocked recovery")
		}
		time.Sleep(3 * time.Second)
		pair()
		if checks.Load() != 2 || hit.Load() != 3 {
			t.Fatal("HTTP readiness erased the RPC failure count")
		}
		time.Sleep(time.Second)
		pair()
		pair()
		if checks.Load() != 3 || hit.Load() != 4 {
			t.Fatal("recovered peer was not tried")
		}
		pair()
		time.Sleep(time.Second)
		pair()
		pair()
		if checks.Load() != 4 || hit.Load() != 6 {
			t.Fatal("successful RPC failed to reset backoff")
		}
	})
}

func TestGatewayPeersUngatedRecovery(t *testing.T) {
	// Other clients have no probe deadline. A slow request after cooldown
	// must not prevent them from using the only available peer.
	p := newPeers([]string{"http://slow"})
	synctest.Test(t, func(t *testing.T) {
		hit := 0
		release := make(chan struct{})
		p.transport = gatewayCall(func(*http.Request) (*http.Response, error) {
			hit++
			switch hit {
			case 1:
				return nil, context.DeadlineExceeded
			case 2:
				<-release
			}
			return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
		})
		call := func() error { return gatewayRequest(t.Context(), p, "/rpc") }
		if call() == nil {
			t.Fatal("expected transport failure")
		}
		time.Sleep(time.Second)
		done := make(chan error, 1)
		go func() { done <- call() }()
		synctest.Wait()
		err := call()
		close(release)
		if <-done != nil || err != nil || hit != 3 {
			t.Fatal("ungated peer was blocked", hit, err)
		}
	})
}

func TestGatewayPeersAllUnavailable(t *testing.T) {
	p, rt := subscriberPeers(t)
	synctest.Test(t, func(t *testing.T) {
		var checks, calls atomic.Int32
		p.transport = gatewayCall(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet {
				checks.Add(1)
				if r.URL.Host == "slow" {
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
			} else if calls.Add(1) <= 2 || r.URL.Host != "healthy" {
				return nil, context.DeadlineExceeded
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})
		pull := func() error { return gatewayRequest(t.Context(), rt, urdrv1connect.ClusterServicePullProcedure) }
		if pull() == nil || pull() == nil {
			t.Fatal("expected both peers to fail")
		}
		time.Sleep(time.Second)
		if pull() == nil {
			t.Fatal("request used a peer before its readiness check")
		}
		synctest.Wait()
		if checks.Load() != 2 || calls.Load() != 2 {
			t.Fatal("unexpected probe or RPC count", checks.Load(), calls.Load())
		}
		if err := pull(); err != nil || calls.Load() != 3 {
			t.Fatal("healthy gateway did not recover", err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if err := pull(); err != nil || checks.Load() != 2 || calls.Load() != 4 {
			t.Fatal("recovering gateway interfered with healthy peer", err)
		}
	})
}
