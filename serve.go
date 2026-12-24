package urdr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	connectcors "connectrpc.com/cors"
	"connectrpc.com/grpcreflect/v2"
	"connectrpc.com/validate"
	"github.com/rs/cors"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/adminsvc"
)

// shutdownGrace is how long Serve waits for requests in flight once ctx
// ends, before closing their connections.
const shutdownGrace = 10 * time.Second

// ServeOption is an option of Serve and Handler: a HandlerOption,
// AdminServer, CORS or RunWith.
type ServeOption interface{ applyServe(*serveConfig) }

// AdminOption is an option of AdminServer and AdminHandler: a
// HandlerOption, AdminStreams or AllowHosts.
type AdminOption interface{ applyAdmin(*serveConfig) }

// HandlerOption is what both the application's server and the admin server
// serve: a service, the events of streams, gRPC reflection, a plain HTTP
// handler, interceptors, middleware, WithoutValidation or EndStreams. It is
// a ServeOption and an AdminOption.
type HandlerOption func(*serveConfig)

func (o HandlerOption) applyServe(c *serveConfig) { o(c) }
func (o HandlerOption) applyAdmin(c *serveConfig) { o(c) }

// serveOnly is a ServeOption that is not an AdminOption.
type serveOnly func(*serveConfig)

func (o serveOnly) applyServe(c *serveConfig) { o(c) }

// adminOnly is an AdminOption that is not a ServeOption.
type adminOnly func(*serveConfig)

func (o adminOnly) applyAdmin(c *serveConfig) { o(c) }

type serveConfig struct {
	interceptors []connect.ServerInterceptor
	validate     bool
	register     []func(*App, *connect.Server)
	routes       []route
	middleware   []func(http.Handler) http.Handler
	run          []RunOption
	// readyz is whether the server answers GET /readyz (the application's,
	// not the admin server).
	readyz bool
	// origins are CORS's.
	origins []string
	// admin is AdminServer's.
	admin *adminServer
	// streams are AdminStreams', and hosts AllowHosts'.
	streams []Readable
	hosts   []string
	// ends are EndStreams'.
	ends []context.Context
	// forwardCommands is ForwardCommands'.
	forwardCommands urdrv1connect.CommandServiceClient
}

type route struct {
	pattern string
	handler http.Handler
}

// adminServer is what AdminServer serves, and where.
type adminServer struct {
	addr string
	opts []AdminOption
}

func newServeConfig(opts []ServeOption) serveConfig {
	c := serveConfig{validate: true, readyz: true}
	for _, opt := range opts {
		opt.applyServe(&c)
	}
	return c
}

func newAdminConfig(opts []AdminOption) serveConfig {
	c := serveConfig{validate: true}
	for _, opt := range opts {
		opt.applyAdmin(&c)
	}
	return c
}

// Service serves a Connect service: its generated Register function and its
// implementation, e.g.
//
//	urdr.Service(cartv1connect.RegisterCartServiceHandler, server)
func Service[H any](register func(*connect.Server, H), impl H) HandlerOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(_ *App, s *connect.Server) { register(s, impl) })
	}
}

// ServeEvents serves the streams' events to other services (EventService).
func ServeEvents(streams ...Exposed) HandlerOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(app *App, s *connect.Server) {
			urdrv1connect.RegisterEventServiceHandler(s, NewEventService(app, streams...))
		})
	}
}

// AdminServer makes Serve serve the operations on reactors
// (AdminService) on a second address, apart from the application's
// services, with what the options name beside it: AdminStreams, AllowHosts,
// and HandlerOptions (services, interceptors, plain HTTP handlers).
// Interceptors and WithoutValidation given to Serve do not apply there; the
// extensions' interceptors do. Listen on a loopback or internal address
// only. Handler ignores it; serve AdminHandler instead. It panics if addr
// is empty, and Serve and Handler panic if it is given twice.
func AdminServer(addr string, opts ...AdminOption) ServeOption {
	if addr == "" {
		panic("urdr: AdminServer without an address")
	}
	return serveOnly(func(c *serveConfig) {
		if c.admin != nil {
			panic("urdr: AdminServer given twice")
		}
		c.admin = &adminServer{addr: addr, opts: opts}
	})
}

// AdminStreams lets AdminService read the streams' events (ReadStream,
// GetEvent, WatchEvents), fold their state (GetStreamState) and show the
// scheduled commands on them in JSON. Without it, AdminService reads none.
func AdminStreams(streams ...Readable) AdminOption {
	return adminOnly(func(c *serveConfig) { c.streams = append(c.streams, streams...) })
}

// AllowHosts lets the admin server answer requests for the host names (the
// Host header, without its port). It answers requests for IP addresses and
// for localhost without it, and refuses other names, so that a page that
// rebinds its own name to the admin server's address cannot call it.
func AllowHosts(names ...string) AdminOption {
	return adminOnly(func(c *serveConfig) { c.hosts = append(c.hosts, names...) })
}

// ServeReflection serves gRPC server reflection (grpc.reflection.v1 and
// v1alpha): the services served, and the protos of every type compiled into
// the program, so that grpcurl, buf curl and the urdr command can call the
// services and decode their messages, the events in AdminService's and
// EventService's responses among them, without a copy of the protos. Its
// RPC streams both ways, so it needs HTTP/2, which Serve speaks
// unencrypted, as does AdminServer. It goes through the interceptors like
// every RPC; serve it only to those who may see every type, e.g. inside
// AdminServer.
func ServeReflection() HandlerOption {
	return func(c *serveConfig) {
		c.register = append(c.register, func(_ *App, s *connect.Server) { grpcreflect.Register(s) })
	}
}

// Interceptors wraps every service's RPCs in the interceptors, outermost
// first (e.g. authentication), inside the extensions' interceptors.
func Interceptors(interceptors ...connect.ServerInterceptor) HandlerOption {
	return func(c *serveConfig) { c.interceptors = append(c.interceptors, interceptors...) }
}

// WithoutValidation stops checking requests against their protovalidate
// rules, which Handler and Serve do by default inside the interceptors.
func WithoutValidation() HandlerOption {
	return func(c *serveConfig) { c.validate = false }
}

// EndStreams ends the server-streaming and bidirectional RPCs being served
// once ctx ends, canceling their contexts (urdr's Subscribe and WatchEvents
// then end as if they had come to their end), and refuses those started
// after it with Unavailable. It is for a server whose shutdown does not end
// its requests' contexts, as an http.Server's Shutdown does not, and waits
// for them: one of another framework's, or of your own. Serve ends the
// admin server's streams without it. It panics on a nil context.
func EndStreams(ctx context.Context) HandlerOption {
	if ctx == nil {
		panic("urdr: EndStreams given a nil context")
	}
	return func(c *serveConfig) { c.ends = append(c.ends, ctx) }
}

// endStreams is EndStreams' interceptor.
func endStreams(end context.Context) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if spec.StreamType&connect.StreamTypeServer == 0 {
				return next(ctx, spec, stream)
			}
			if end.Err() != nil {
				return connect.Errorf(connect.CodeUnavailable, "the server is stopping")
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(end, cancel)()
			return next(ctx, spec, stream)
		}
	}
}

// HTTP serves a plain HTTP handler beside the services, e.g. a webhook, on
// an http.ServeMux pattern. One for GET /readyz (a pattern with no method
// or with GET) replaces the application's server's own (Handler).
func HTTP(pattern string, h http.Handler) HandlerOption {
	return func(c *serveConfig) { c.routes = append(c.routes, route{pattern, h}) }
}

// Middleware wraps what the server serves (its services and plain HTTP
// handlers; not urdr's /readyz and CORS preflights) in the middleware, the
// first given outermost: e.g.
// authentication that sends a browser to sign in, as admin.Authenticate
// does. On the admin server it runs after the host check (AllowHosts). It
// panics on a nil middleware.
func Middleware(m func(http.Handler) http.Handler) HandlerOption {
	if m == nil {
		panic("urdr: Middleware given nil")
	}
	return func(c *serveConfig) { c.middleware = append(c.middleware, m) }
}

// CORS lets web pages from the origins call the services from a browser
// (e.g. with connect-web), answering their preflight requests and adding
// the CORS headers to the responses: the methods and headers the Connect
// and gRPC-Web protocols use, Authorization, and the trace context
// (traceparent, tracestate, baggage). An origin is an http or https
// scheme, a host and a port other than the scheme's default, as a browser
// sends it, e.g. "https://app.example.com" or "http://localhost:5173";
// "*" as the host's first label allows its subdomains
// ("https://*.example.com"). The pages may send cookies (credentials).
// "*" alone allows every origin, without cookies. CORS given again adds
// its origins. It answers before Middleware, so that a preflight request
// needs no authentication. An application that needs other headers serves
// its own CORS handler instead, as Middleware. It panics when no origin is
// given, on an origin of another form (with a path, "null"), and on "*"
// among other origins (when the server is made).
func CORS(origins ...string) ServeOption {
	if len(origins) == 0 {
		panic("urdr: CORS requires an origin")
	}
	for _, o := range origins {
		if o == "*" {
			continue
		}
		if err := checkOrigin(o); err != nil {
			panic(fmt.Sprintf("urdr: CORS given %q: %v", o, err))
		}
	}
	return serveOnly(func(c *serveConfig) { c.origins = append(c.origins, origins...) })
}

// mixesEvery reports whether origins has "*" and another origin.
func mixesEvery(origins []string) bool {
	return slices.Contains(origins, "*") && slices.ContainsFunc(origins, func(o string) bool { return o != "*" })
}

// newCORS returns the CORS handler for the origins, or nil for none.
func newCORS(origins []string) *cors.Cors {
	if len(origins) == 0 {
		return nil
	}
	every := slices.Contains(origins, "*")
	if mixesEvery(origins) {
		panic("urdr: CORS given \"*\" among other origins; \"*\" alone allows every origin")
	}
	return cors.New(cors.Options{
		AllowedOrigins:   origins,
		AllowedMethods:   connectcors.AllowedMethods(),
		AllowedHeaders:   append(connectcors.AllowedHeaders(), "Authorization", "Traceparent", "Tracestate", "Baggage"),
		ExposedHeaders:   connectcors.ExposedHeaders(),
		AllowCredentials: !every,
		// How long a browser may keep a preflight's answer: two hours,
		// what Chromium allows at most.
		MaxAge: int((2 * time.Hour).Seconds()),
	})
}

// checkOrigin returns why o is not an origin as a browser sends it, which
// CORS takes: an http or https scheme, a host whose first label may be
// "*", and a port other than the scheme's default.
func checkOrigin(o string) error {
	scheme, rest, ok := strings.Cut(o, "://")
	if !ok || (scheme != "http" && scheme != "https") {
		return errors.New("an origin starts with http:// or https://")
	}
	var port string
	var hasPort bool
	if strings.HasPrefix(rest, "[") {
		end := strings.Index(rest, "]")
		if end < 0 || net.ParseIP(rest[1:end]) == nil {
			return errors.New("the IPv6 address is not one")
		}
		if after := rest[end+1:]; after != "" {
			if port, hasPort = strings.CutPrefix(after, ":"); !hasPort {
				return errors.New(originForm)
			}
		}
	} else {
		var host string
		host, port, hasPort = strings.Cut(rest, ":")
		host = strings.TrimPrefix(host, "*.")
		if host == "" || strings.ContainsAny(host, "*/?#@[] ") || strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") {
			return errors.New(originForm)
		}
	}
	if hasPort {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
			return errors.New("the port is not one a browser sends")
		}
		if (scheme == "http" && n == 80) || (scheme == "https" && n == 443) {
			return errors.New("browsers leave out the scheme's default port; leave it out")
		}
	}
	return nil
}

// originForm says what checkOrigin takes.
const originForm = "an origin is a scheme, a host and an optional port, with no path; \"*\" may only be the host's first label"

// RunWith chooses what Serve's Run runs (Only, Except): everything, by
// default. Handler ignores it.
func RunWith(opts ...RunOption) ServeOption {
	return serveOnly(func(c *serveConfig) { c.run = append(c.run, opts...) })
}

// Handler returns the HTTP handler serving what the options name. The
// extensions' interceptors (Extender.Interceptors) wrap the RPCs outside the
// application's. Requests to a service are checked against the rules in
// their proto (protovalidate) inside the interceptors, so a rejected
// request is still traced, and before the implementation runs. It answers
// GET /readyz with Check: 200 when the process is ready, 503 when it is
// not, before the middleware, so that a probe needs no credentials. It
// ignores AdminServer and RunWith.
//
// When a service has a command RPC whose request has a urdr.v1.Resend, the
// handler serves urdr.v1.CommandService too, which prepares such requests and
// looks up their decisions. The application's interceptors see such a question
// as a call of the command's own RPC with its request, but the RPC's handler
// does not run. The extensions' interceptors, and middleware that goes by the
// path, see the CommandService.
func (a *App) Handler(opts ...ServeOption) http.Handler {
	return a.handler(newServeConfig(opts))
}

// Procedures returns the procedures Handler serves with the options, the
// paths of their RPCs (such as /cart.v1.CartService/AddItem), in order: for
// another framework's router to hand urdr its RPCs alone. It leaves out
// what HTTP serves and /readyz, and the paths under a service's that are
// none of its RPCs, which Handler answers with Unimplemented.
func (a *App) Procedures(opts ...ServeOption) []string {
	c := newServeConfig(opts)
	srv := connect.NewServer()
	for _, register := range c.register {
		register(a, srv)
	}
	a.commandServer(c).serve(srv)
	var procedures []string
	for spec := range srv.Specs() {
		procedures = append(procedures, spec.Procedure)
	}
	slices.Sort(procedures)
	return procedures
}

// AdminHandler returns the HTTP handler AdminServer serves: AdminService,
// and what the options name, as Handler serves them. It answers only
// requests for the hosts AllowHosts allows (refusing an RPC with
// PermissionDenied and anything else with 403 Forbidden). Serve it on an
// http.Server of your own when not serving with Serve. A WatchEvents
// stream ends when its request's context does, which an http.Server's
// Shutdown does not end: end it with EndStreams.
func (a *App) AdminHandler(opts ...AdminOption) http.Handler {
	h, _ := a.adminHandler(opts)
	return h
}

// adminHandler returns AdminHandler's handler, and what ends its
// WatchEvents streams.
func (a *App) adminHandler(opts []AdminOption) (http.Handler, func()) {
	c := newAdminConfig(opts)
	service := newAdminService(a, c.streams...)
	c.register = append([]func(*App, *connect.Server){func(_ *App, s *connect.Server) {
		urdrv1connect.RegisterAdminServiceHandler(s, service)
	}}, c.register...)
	hosts := c.hosts
	return adminsvc.AllowHosts(a.handler(c), func(host string) bool {
		return adminsvc.Local(host) || adminsvc.Named(host, hosts)
	}, "allow it with AllowHosts"), service.Stop
}

// compressMinBytes is the size below which a message is sent
// uncompressed, whatever the client accepts: compressing a small message,
// such as each event of a subscription, costs more CPU than the bytes it
// saves.
const compressMinBytes = 1024

func (a *App) commandServer(c serveConfig) *commandServer {
	return &commandServer{local: NewCommandService(a), forward: c.forwardCommands}
}

func (a *App) handler(c serveConfig) http.Handler {
	interceptors := []connect.ServerInterceptor{vetted}
	interceptors = append(interceptors, a.interceptors...)
	commands := a.commandServer(c)
	interceptors = append(interceptors, commands.intercept)
	interceptors = append(interceptors, c.interceptors...)
	for _, end := range c.ends {
		interceptors = append(interceptors, endStreams(end))
	}
	if c.validate {
		interceptors = append(interceptors, validate.NewServerInterceptor())
	}
	srv := connect.NewServer(interceptors...)
	for _, register := range c.register {
		register(a, srv)
	}
	commands.serve(srv)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, srv, connecthttp.WithCompressMinBytes(compressMinBytes))
	for _, r := range c.routes {
		mux.Handle(r.pattern, r.handler)
	}
	var h http.Handler = mux
	for _, m := range slices.Backward(c.middleware) {
		h = m(h)
	}
	if c.readyz && !slices.ContainsFunc(c.routes, servesReadyz) {
		h = a.readyz(h)
	}
	if cors := newCORS(c.origins); cors != nil {
		h = cors.Handler(h)
	}
	return h
}

// servesReadyz reports whether the application serves GET /readyz itself,
// in place of urdr's: on a pattern for the path /readyz (or the subtree
// /readyz/), on any host, with no method or GET (which HEAD takes too).
func servesReadyz(r route) bool {
	pattern := strings.TrimSpace(r.pattern)
	method := ""
	if i := strings.IndexAny(pattern, " \t"); i >= 0 {
		method, pattern = pattern[:i], strings.TrimLeft(pattern[i:], " \t")
	}
	if method != "" && method != http.MethodGet {
		return false
	}
	i := strings.Index(pattern, "/")
	if i < 0 {
		return false
	}
	path := pattern[i:]
	return path == "/readyz" || path == "/readyz/" || path == "/readyz/{$}"
}

// readyz answers GET (and HEAD) /readyz with App.Check, before the
// middleware, so that a probe needs no authentication: 200 when the
// process is ready, 503 when it is not, without the reason, which may
// say more than the public should read (Status and the logs tell it).
// It checks at most once a second, answering the requests meanwhile with
// the last result, so that requests from anyone cost the database little.
func (a *App) readyz(next http.Handler) http.Handler {
	var (
		mu      sync.Mutex
		checked time.Time
		ready   bool
	)
	check := func(ctx context.Context) bool {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(checked) >= time.Second {
			// A probe that hung up does not make the process unready.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			ready = a.Check(ctx) == nil
			cancel()
			checked = time.Now()
		}
		return ready
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if !check(r.Context()) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
}

// newHTTPServer returns a server for the handler over HTTP/1.1 and
// unencrypted HTTP/2.
func newHTTPServer(h http.Handler) *http.Server {
	srv := &http.Server{Handler: h, Protocols: new(http.Protocols)}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	return srv
}

// Serve starts the extensions (StartExtensions), runs the App (Run) and
// serves what the options name (Handler) on the address, and the admin
// server's (AdminHandler) on AdminServer's address, over HTTP/1.1 and
// unencrypted HTTP/2 (Connect, gRPC and gRPC-Web all work), until ctx
// ends or Close is called; an empty address is ":http", as for
// http.Server. After Close it returns ErrClosed. It listens on the
// addresses before starting anything, and returns the error if one cannot
// be listened on or an extension fails to start.
// Once ctx ends or Close is called, it stops accepting requests, waits up to 10 seconds for
// those in flight (and closes the rest, e.g. Subscribe streams), stops
// Run, stops the extensions, and returns nil; if a server fails, it stops
// the other the same way and returns the error.
//
// It is for an application served on its own; to serve with TLS or with
// other settings, serve Handler (and AdminHandler) with an http.Server
// and run StartExtensions and Run beside it.
func (a *App) Serve(ctx context.Context, addr string, opts ...ServeOption) error {
	ctx, done, ok := a.enter(ctx)
	if !ok {
		return ErrClosed
	}
	defer done()
	c := newServeConfig(opts)
	if addr == "" {
		addr = ":http"
	}
	servers := []*http.Server{newHTTPServer(a.handler(c))}
	addrs := []string{addr}
	if c.admin != nil {
		h, stop := a.adminHandler(c.admin.opts)
		srv := newHTTPServer(h)
		// The console's watches would hold the shutdown up.
		srv.RegisterOnShutdown(stop)
		servers = append(servers, srv)
		addrs = append(addrs, c.admin.addr)
	}
	var listeners []net.Listener
	closeListeners := func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}
	for _, addr := range addrs {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			closeListeners()
			return err
		}
		listeners = append(listeners, l)
	}

	stopExtensions, err := a.StartExtensions(ctx)
	if err != nil {
		closeListeners()
		return err
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
		defer cancel()
		if err := stopExtensions(stopCtx); err != nil {
			slog.WarnContext(ctx, "urdr: stopping the extensions failed", "error", err)
		}
	}()

	// Run outlives ctx until the requests in flight are done, since they
	// may await reactors.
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

	served := make(chan error, len(servers))
	for i, srv := range servers {
		go func() { served <- srv.Serve(listeners[i]) }()
	}
	var failed error
	select {
	case failed = <-served:
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancel()
	var wg sync.WaitGroup
	for _, srv := range servers {
		wg.Go(func() {
			if err := srv.Shutdown(shutdownCtx); err != nil {
				_ = srv.Close()
			}
		})
	}
	wg.Wait()
	remaining := len(servers)
	if failed != nil {
		remaining--
	}
	for range remaining {
		if err := <-served; failed == nil && !errors.Is(err, http.ErrServerClosed) {
			failed = err
		}
	}
	if errors.Is(failed, http.ErrServerClosed) {
		return nil
	}
	return failed
}
