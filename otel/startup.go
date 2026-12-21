package otel

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run"
)

// Startup starts the SDK before migration and installs RPC instrumentation
// without starting a second SDK. Pass it to run.Config.Telemetry.
func Startup(service string) run.Telemetry {
	return func(ctx context.Context) (urdr.Option, func(context.Context) error, error) {
		stop, err := Start(ctx, WithServiceName(service))
		if err != nil {
			return nil, nil, err
		}
		return urdr.WithExtensions(New(WithoutSDKSetup())), stop, nil
	}
}
