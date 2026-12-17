package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	sdk "github.com/mashiro/urdr/otel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func capacityTelemetryEnabled() bool {
	return os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" && os.Getenv("OTEL_SDK_DISABLED") == "false"
}

func startCapacityTelemetry() (func() error, error) {
	shutdown, err := sdk.Start(context.Background())
	if err != nil {
		return nil, err
	}
	return func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return shutdown(ctx)
	}, nil
}

// Serve the same handlers with a graceful stop so the SDK can export the last batch.
func serveCapacity(addr string, h http.Handler, run func(context.Context)) (err error) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if capacityTelemetryEnabled() {
		stop, e := startCapacityTelemetry()
		if e != nil {
			return e
		}
		defer func() { err = errors.Join(err, stop()) }()
		h = capacityHandler(h)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if run != nil {
			run(ctx)
		}
	}()
	server := &http.Server{Addr: addr, Handler: h}
	closed := make(chan error, 1)
	go func() { closed <- server.ListenAndServe() }()
	select {
	case e := <-closed:
		return e
	case <-ctx.Done():
		flush, finish := context.WithTimeout(context.Background(), 4*time.Second)
		defer finish()
		err = server.Shutdown(flush)
		select {
		case <-done:
			return err
		case <-flush.Done():
			return errors.Join(err, flush.Err())
		}
	}
}

func capacityHandler(next http.Handler) http.Handler {
	tracer := otel.Tracer("urdr.fdb")
	duration, _ := otel.Meter("urdr.fdb").Float64Histogram("urdr.fdb.http.duration")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		headers := propagation.HeaderCarrier(r.Header)
		ctx := otel.GetTextMapPropagator().Extract(r.Context(), headers)
		name := r.URL.Path
		if strings.HasPrefix(name, "/add/") {
			name = "/add/{id}"
		}
		ctx, span := tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		otel.GetTextMapPropagator().Inject(ctx, headers)
		next.ServeHTTP(w, r.WithContext(ctx))
		duration.Record(ctx, time.Since(start).Seconds())
	})
}

type capacityTransport struct{ next http.RoundTripper }

func (c capacityTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx, span := otel.Tracer("urdr.fdb").Start(r.Context(), r.URL.Path, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	req := r.Clone(ctx)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	res, err := c.next.RoundTrip(req)
	if err != nil || res.StatusCode >= 400 {
		span.SetStatus(codes.Error, "RPC failed")
	}
	return res, err
}

func capacityClient(endpoints string) (string, *http.Client) {
	hosts := strings.Split(endpoints, ",")
	next := http.DefaultTransport
	var timeout time.Duration
	if os.Getenv("ROLE") == "writer" && os.Getenv("FDB_WRITER_POOL") == "1" {
		pool := http.DefaultTransport.(*http.Transport).Clone()
		pool.MaxIdleConnsPerHost = 64
		if os.Getenv("FDB_REUSE") == "1" {
			pool.MaxIdleConnsPerHost = 256
			pool.MaxIdleConns = 256
		}
		if os.Getenv("FDB_WRITER_LIMIT") == "1" {
			pool.MaxConnsPerHost = 32
		}
		next = pool
	}
	if len(hosts) > 1 {
		peers := newPeers(hosts)
		peers.transport = next
		next = peers
		if os.Getenv("ROLE") == "subscriber" {
			var observeWait func(time.Duration)
			if os.Getenv("FDB_SAMPLE") == "1" {
				next = phaseTransport{next}
				observeWait = deliverySample.wait.record
			}
			if os.Getenv("FDB_PULL_GATE") == "1" {
				// Release the shared slot on a stalled reply. Allow the next
				// worker to wait for that slot and still use its own header
				// budget. The client deadline also covers response bodies.
				tr := http.DefaultTransport.(*http.Transport).Clone()
				tr.ResponseHeaderTimeout = time.Second
				peers.transport = tr
				// Limit repeated stalls without waiting out a full grant lease.
				peers.maxDelay = 8 * time.Second
				timeout = 4 * time.Second
				next = newPullGate(next, observeWait)
			}
		}
	}
	enabled := capacityTelemetryEnabled()
	if enabled {
		next = capacityTransport{next: next}
	}
	if next == http.DefaultTransport {
		return endpoints, nil
	}
	return hosts[0], &http.Client{Transport: next, Timeout: timeout}
}
