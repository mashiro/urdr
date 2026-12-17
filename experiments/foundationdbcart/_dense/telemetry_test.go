package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

// TestCapacityTelemetry exercises context propagation without sending a request.
func TestCapacityTelemetry(t *testing.T) {
	if !capacityTelemetryEnabled() {
		t.Skip("requires an isolated OTLP receiver")
	}
	stop, err := startCapacityTelemetry()
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/add/cart-123", nil)
	handler := capacityHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanContextFromContext(r.Context())
		if !span.IsValid() || !span.IsSampled() {
			t.Error("missing sampled context")
		}
		w.WriteHeader(200)
	}))
	recorder := httptest.NewRecorder()
	client := capacityTransport{next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("traceparent") == "" {
			t.Error("no traceparent")
		}
		handler.ServeHTTP(recorder, r)
		return recorder.Result(), nil
	})}
	res, err := client.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
