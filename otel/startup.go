package otel

import (
	"cmp"
	"context"
	"os"

	"github.com/mashiro/urdr"
)

// Startup is urdr.Config's Telemetry. It sets up the SDK as Start does,
// before the App migrates, so that the migration is traced too, and traces
// and measures each RPC. OTEL_SERVICE_NAME overrides the service's name.
//
// Unlike New and Start, which send to localhost by default, it sends only the
// signals that have a destination: all three with
// OTEL_EXPORTER_OTLP_ENDPOINT, or one with, for traces,
// OTEL_EXPORTER_OTLP_TRACES_ENDPOINT or OTEL_TRACES_EXPORTER. Without any it
// does nothing.
func Startup(service string) urdr.Telemetry {
	return func(ctx context.Context) (urdr.Option, func(context.Context) error, error) {
		if !hasDestination("TRACES") && !hasDestination("METRICS") && !hasDestination("LOGS") {
			return nil, nil, nil
		}
		stop, err := Start(ctx, WithServiceName(service), func(c *config) { c.needDestination = true })
		if err != nil {
			return nil, nil, err
		}
		return urdr.WithExtensions(New(WithoutSDKSetup())), stop, nil
	}
}

// hasDestination reports whether the environment says where to send a signal
// (TRACES, METRICS or LOGS).
func hasDestination(signal string) bool {
	exporter := os.Getenv("OTEL_" + signal + "_EXPORTER")
	return exporter != "none" && cmp.Or(exporter, os.Getenv("OTEL_EXPORTER_OTLP_"+signal+"_ENDPOINT"), os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != ""
}

// sends reports whether to set up a signal.
func (c *config) sends(signal string) bool {
	return !c.needDestination || hasDestination(signal)
}
