// Command stub stands in for otelop and the OpenTelemetry Collector in
// the rehearsal, which has no network to install them from. It accepts
// OTLP on the --otlp-grpc address and, on SIGTERM, writes how many spans
// and metrics each service sent to --storage-path.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	metrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	traces "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
)

// sink counts what arrives by service name.
type sink struct {
	traces.UnimplementedTraceServiceServer
	metrics.UnimplementedMetricsServiceServer
	mu       sync.Mutex
	Spans    map[string]int
	Exported map[string]int
}

func service(r *resource.Resource) string {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == "service.name" {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func (s *sink) Export(_ context.Context, in *traces.ExportTraceServiceRequest) (*traces.ExportTraceServiceResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range in.GetResourceSpans() {
		for _, scope := range r.GetScopeSpans() {
			s.Spans[service(r.GetResource())] += len(scope.GetSpans())
		}
	}
	return &traces.ExportTraceServiceResponse{}, nil
}

// metricSink gives the metrics service its own Export method.
type metricSink struct {
	metrics.UnimplementedMetricsServiceServer
	*sink
}

func (s metricSink) Export(_ context.Context, in *metrics.ExportMetricsServiceRequest) (*metrics.ExportMetricsServiceResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range in.GetResourceMetrics() {
		for _, scope := range r.GetScopeMetrics() {
			s.Exported[service(r.GetResource())] += len(scope.GetMetrics())
		}
	}
	return &metrics.ExportMetricsServiceResponse{}, nil
}

func run() error {
	var listen, storage string
	for i, arg := range os.Args[:len(os.Args)-1] {
		switch arg {
		case "--otlp-grpc":
			listen = os.Args[i+1]
		case "--storage-path":
			storage = os.Args[i+1]
		}
	}
	s := &sink{Spans: map[string]int{}, Exported: map[string]int{}}
	server := grpc.NewServer()
	if listen != "" {
		ln, err := net.Listen("tcp4", listen)
		if err != nil {
			return err
		}
		traces.RegisterTraceServiceServer(server, s)
		metrics.RegisterMetricsServiceServer(server, metricSink{sink: s})
		go func() { _ = server.Serve(ln) }()
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, os.Interrupt)
	<-stop
	server.GracefulStop()
	if storage == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := json.Marshal(map[string]any{"Spans": s.Spans, "Metrics": s.Exported})
	if err != nil {
		return err
	}
	return os.WriteFile(storage, b, 0600)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
