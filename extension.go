package urdr

import (
	"context"
	"errors"
	"slices"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Extension adds to an App what urdr leaves to other packages, such as
// telemetry (the otel package). New calls it with an Extender once the App's other
// options are applied.
type Extension func(*Extender)

// WithExtensions extends the App with the extensions, in order.
func WithExtensions(exts ...Extension) Option {
	return func(a *App) { a.extensions = append(a.extensions, exts...) }
}

// Extender is what an Extension changes the App through. It is valid only
// while the Extension runs; using it later panics.
type Extender struct {
	app *App
}

func (x *Extender) use() *App {
	if x.app == nil {
		panic("urdr: an Extender used after its Extension returned; extend the App inside the Extension")
	}
	return x.app
}

// TracerProvider sets where urdr's spans go (the global provider by
// default).
func (x *Extender) TracerProvider(tp trace.TracerProvider) { x.use().tracerProvider = tp }

// MeterProvider sets where urdr's metrics go (the global provider by
// default).
func (x *Extender) MeterProvider(mp metric.MeterProvider) { x.use().meterProvider = mp }

// Interceptors wraps every RPC that Handler and Serve serve in the
// interceptors, outside the application's Interceptors. Extensions'
// interceptors wrap the RPCs in the order the extensions were given,
// outermost first.
func (x *Extender) Interceptors(interceptors ...connect.ServerInterceptor) {
	a := x.use()
	a.interceptors = append(a.interceptors, interceptors...)
}

// OnStart runs start when the App's extensions start (Serve, or
// StartExtensions); the function it returns runs when they stop.
func (x *Extender) OnStart(start func(context.Context) (stop func(context.Context) error, err error)) {
	a := x.use()
	a.starts = append(a.starts, start)
}

// extend runs the extensions.
func (a *App) extend() {
	for _, ext := range a.extensions {
		x := &Extender{app: a}
		ext(x)
		x.app = nil
	}
}

// StartExtensions starts the extensions, in the order they were given, and
// returns a function stopping them in the reverse order. If one fails to
// start, those started are stopped and the error is returned. Serve calls
// it; an application serving Handler itself calls it once before Run.
func (a *App) StartExtensions(ctx context.Context) (stop func(context.Context) error, err error) {
	var stops []func(context.Context) error
	stopAll := func(ctx context.Context) error {
		var errs []error
		for _, s := range slices.Backward(stops) {
			errs = append(errs, s(ctx))
		}
		return errors.Join(errs...)
	}
	for _, start := range a.starts {
		s, err := start(ctx)
		if err != nil {
			return nil, errors.Join(err, stopAll(ctx))
		}
		if s != nil {
			stops = append(stops, s)
		}
	}
	return stopAll, nil
}
