package urdr

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/grpcreflect/v2"
	"connectrpc.com/validate"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// shutdownGrace is how long Serve waits for requests in flight once ctx
// ends, before closing their connections.
const shutdownGrace = 10 * time.Second

// ServeOption is what Handler and Serve serve: a service, the events of
// streams, reflection, a plain HTTP handler, or interceptors.
type ServeOption func(*serveConfig)

type serveConfig struct {
	interceptors []connect.ServerInterceptor
	validate     bool
	register     []func(*App, *connect.Server)
	routes       []route
	run          []RunOption
}

type route struct {
	pattern string
	handler http.Handler
}

// Service serves a Connect service: its generated Register function and its
// implementation, e.g.
//
//	urdr.Service(cartv1connect.RegisterCartServiceHandler, server)
func Service[H any](register func(*connect.Server, H), impl H) ServeOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(_ *App, s *connect.Server) { register(s, impl) })
	}
}

// ServeEvents serves the streams' events to other services (EventService).
func ServeEvents(streams ...Exposed) ServeOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(app *App, s *connect.Server) {
			urdrv1connect.RegisterEventServiceHandler(s, NewEventService(app, streams...))
		})
	}
}

// ServeAdmin serves the operations on projections and reactors
// (AdminService), reading the streams' events for ReadStream. Serve it only
// to operators, e.g. behind an interceptor that checks who calls.
func ServeAdmin(streams ...Exposed) ServeOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(app *App, s *connect.Server) {
			urdrv1connect.RegisterAdminServiceHandler(s, NewAdminService(app, streams...))
		})
	}
}

// ServeReflection serves gRPC server reflection (grpc.reflection.v1 and
// v1alpha): the services served, and the protos of every type compiled into
// the program, so that grpcurl, buf curl and the urdr command can call the
// services and decode their messages, the events in AdminService's and
// EventService's responses among them, without a copy of the protos. Its
// RPC streams both ways, so it needs HTTP/2, which Serve speaks
// unencrypted. It goes through the interceptors like every RPC; serve it
// only to those who may see every type, e.g. behind the interceptor that
// lets operators alone into AdminService.
func ServeReflection() ServeOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(_ *App, s *connect.Server) { grpcreflect.Register(s) })
	}
}

// Interceptors wraps every service's RPCs in the interceptors, outermost
// first (e.g. authentication), inside the extensions' interceptors.
func Interceptors(interceptors ...connect.ServerInterceptor) ServeOption {
	return func(c *serveConfig) { c.interceptors = append(c.interceptors, interceptors...) }
}

// WithoutValidation stops checking requests against their protovalidate
// rules, which Handler and Serve do by default inside the interceptors.
func WithoutValidation() ServeOption {
	return func(c *serveConfig) { c.validate = false }
}

// HTTP serves a plain HTTP handler beside the services, e.g. a health
// check, on an http.ServeMux pattern.
func HTTP(pattern string, h http.Handler) ServeOption {
	return func(c *serveConfig) { c.routes = append(c.routes, route{pattern, h}) }
}

// RunWith chooses what Serve's Run runs (Only, Except): everything, by
// default. Handler ignores it.
func RunWith(opts ...RunOption) ServeOption {
	return func(c *serveConfig) { c.run = append(c.run, opts...) }
}

// Handler returns the HTTP handler serving what the options name. The
// extensions' interceptors (Extender.Interceptors) wrap the RPCs outside the
// application's. Requests to a service are checked against the rules in
// their proto (protovalidate) inside the interceptors, so a rejected
// request is still traced, and before the implementation runs.
func (a *App) Handler(opts ...ServeOption) http.Handler {
	c := serveConfig{validate: true}
	for _, opt := range opts {
		opt(&c)
	}
	var interceptors []connect.ServerInterceptor
	interceptors = append(interceptors, a.interceptors...)
	interceptors = append(interceptors, c.interceptors...)
	if c.validate {
		interceptors = append(interceptors, validate.NewServerInterceptor())
	}
	srv := connect.NewServer(interceptors...)
	for _, register := range c.register {
		register(a, srv)
	}
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv)
	for _, r := range c.routes {
		mux.Handle(r.pattern, r.handler)
	}
	return mux
}

// Serve starts the extensions (StartExtensions), runs the App (Run) and
// serves what the options name (Handler) on the address, over HTTP/1.1 and
// unencrypted HTTP/2 (Connect, gRPC and gRPC-Web all work), until ctx
// ends. It then stops accepting requests, waits up to 10 seconds for those
// in flight (and closes the rest, e.g. Subscribe streams), stops Run, stops
// the extensions, and returns nil. It returns the error if an extension
// fails to start or the address cannot be listened on.
//
// It is for an application served on its own; to serve with TLS or with
// other settings, serve Handler with an http.Server and run
// StartExtensions and Run beside it.
func (a *App) Serve(ctx context.Context, addr string, opts ...ServeOption) error {
	stopExtensions, err := a.StartExtensions(ctx)
	if err != nil {
		return err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
		defer cancel()
		if err := stopExtensions(stopCtx); err != nil {
			slog.WarnContext(ctx, "urdr: stopping the extensions failed", "error", err)
		}
	}()

	var c serveConfig
	for _, opt := range opts {
		opt(&c)
	}
	srv := &http.Server{Addr: addr, Handler: a.Handler(opts...), Protocols: new(http.Protocols)}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)

	// Run outlives ctx until the requests in flight are done, since they
	// may await background projections.
	runCtx, stopRun := context.WithCancel(context.WithoutCancel(ctx))
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		a.Run(runCtx, c.run...)
	}()
	defer func() {
		stopRun()
		<-ran
	}()

	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
