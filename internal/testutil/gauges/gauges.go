// Package gauges reads metrics in tests.
package gauges

import (
	"testing"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// ByReactor collects the values of an integer gauge by reactor name.
func ByReactor(t testing.TB, reader *metric.ManualReader, gauge string) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[int64]); ok && m.Name == gauge {
				for _, dp := range g.DataPoints {
					name, _ := dp.Attributes.Value("urdr.reactor")
					out[name.AsString()] = dp.Value
				}
			}
		}
	}
	return out
}
