package urdr_test

import (
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// named returns the ended spans with the name.
func (tr *traced) named(name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range tr.spans.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// spanWhere returns an ended span with the name that ok accepts, failing
// the test when there is none within ten seconds.
func (tr *traced) spanWhere(t *testing.T, name string, ok func(sdktrace.ReadOnlySpan) bool) sdktrace.ReadOnlySpan {
	t.Helper()
	var found sdktrace.ReadOnlySpan
	eventually(t, "a span named "+name+" as wanted", func() bool {
		for _, s := range tr.named(name) {
			if ok(s) {
				found = s
				return true
			}
		}
		return false
	})
	return found
}
