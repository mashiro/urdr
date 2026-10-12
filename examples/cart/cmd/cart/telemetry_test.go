package main

import (
	"context"
	"testing"

	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

func serviceName(t *testing.T) string {
	t.Helper()
	res, err := newResource(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	v, _ := res.Set().Value(semconv.ServiceNameKey)
	return v.AsString()
}

func TestTheServiceNameDefaultsToTheExamples(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
	if got := serviceName(t); got != "urdr-example-cart" {
		t.Errorf("service.name = %q", got)
	}
}

func TestTheEnvironmentOverridesTheServiceName(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "from-service-name")
	if got := serviceName(t); got != "from-service-name" {
		t.Errorf("service.name = %q, want OTEL_SERVICE_NAME", got)
	}
	t.Setenv("OTEL_SERVICE_NAME", "")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attributes")
	if got := serviceName(t); got != "from-attributes" {
		t.Errorf("service.name = %q, want OTEL_RESOURCE_ATTRIBUTES", got)
	}
}
