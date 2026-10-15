package urdrotel

import (
	"testing"

	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

func serviceName(t *testing.T, opts ...Option) string {
	t.Helper()
	var c config
	for _, opt := range opts {
		opt(&c)
	}
	res, err := c.resource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	v, _ := res.Set().Value(semconv.ServiceNameKey)
	return v.AsString()
}

func TestTheServiceNameIsWithServiceNames(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
	if got := serviceName(t, WithServiceName("cart")); got != "cart" {
		t.Errorf("service.name = %q, want cart", got)
	}
}

func TestTheEnvironmentOverridesTheServiceName(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "from-service-name")
	if got := serviceName(t, WithServiceName("cart")); got != "from-service-name" {
		t.Errorf("service.name = %q, want OTEL_SERVICE_NAME", got)
	}
	t.Setenv("OTEL_SERVICE_NAME", "")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attributes")
	if got := serviceName(t, WithServiceName("cart")); got != "from-attributes" {
		t.Errorf("service.name = %q, want OTEL_RESOURCE_ATTRIBUTES", got)
	}
}
