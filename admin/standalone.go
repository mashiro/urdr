// Package admin serves urdr's web console: Console on an application's
// admin server, and Standalone, which operates an application from its
// database alone, without the application's code, serving AdminService
// from what the application recorded there. Serve serves Standalone on an
// address, for a small command of the application's own that opens its
// store; the urdr command reaches it with --addr.
package admin

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// Option configures Standalone and Serve.
type Option func(*config)

type config struct {
	actor string
	auth  Auth
	hosts []string
	// named is whether only the hosts are answered (WithOnlyHosts).
	named    bool
	readOnly bool
}

// WithActor sets who the rebuilds, retries, resumes, skips, pauses and
// unschedulings are recorded as requested by: a label the operator
// chooses, not a proof of who they are.
func WithActor(name string) Option {
	return func(c *config) { c.actor = name }
}

// WithAuth makes Standalone serve only the requests the auth
// authenticates, the console's files too, and refuse the others. The
// user it authenticates is who the rebuilds, retries, resumes, skips,
// pauses and unschedulings are recorded as requested by, and a user who
// is not an operator is refused what changes the application, as
// WithReadOnly refuses it. WithAuth panics on the zero Auth, and
// Standalone panics when WithActor is given too.
func WithAuth(a Auth) Option {
	if a.authenticate == nil {
		panic("admin: WithAuth given the zero Auth: make it with BasicAuth, OIDCAuth or AuthFunc")
	}
	return func(c *config) { c.auth = a }
}

// WithHosts makes Standalone answer requests for the host names too (the
// Host header, without its port). It answers requests for IP addresses
// and for localhost, as urdr.AdminServer does, and refuses other names, so
// that a page that rebinds its name to the server's address (DNS
// rebinding) cannot call it.
func WithHosts(names ...string) Option {
	return func(c *config) { c.hosts = append(c.hosts, names...) }
}

// WithOnlyHosts makes Standalone answer requests for the host names alone,
// not for IP addresses and localhost: for a server that others reach,
// behind a proxy that authenticates them and sends one of the names, so
// that a browser opening its address does not reach it around the proxy.
// It is not an access check, since any client can send one of the names:
// let the network admit only the proxy. Serve requires it at an address
// that is not a loopback one. Standalone panics when no option names a
// host.
func WithOnlyHosts(names ...string) Option {
	return func(c *config) {
		c.hosts = append(c.hosts, names...)
		c.named = true
	}
}

// WithReadOnly makes Standalone refuse what changes the application
// (rebuilding, resuming, skipping, pausing, retrying and canceling) with
// PermissionDenied, to every user.
func WithReadOnly() Option {
	return func(c *config) { c.readOnly = true }
}

// Standalone returns an HTTP handler serving urdr.v1.AdminService over
// Connect for the application whose database the store opens, from what
// its processes record there while they run (see inUse): it reports the
// status, reads the events of every stream type recorded (as stored, since
// upcasting is the application's code) and the scheduled commands, resumes
// and skips projections, pauses and resumes reactors and cancels scheduled
// commands itself, and records rebuilds and retries for a process running
// the projection or reactor to carry out. It serves the web console at "/"
// (ConsoleHandler). The store's database must be migrated by the
// application. A WatchEvents stream ends when its request's context does,
// which an http.Server's Shutdown does not end: give the server a
// BaseContext that ends when it shuts down, or Close it after a while.
func Standalone(s store.Store, opts ...Option) http.Handler {
	var c config
	for _, opt := range opts {
		opt(&c)
	}
	if c.named && len(c.hosts) == 0 {
		panic("admin: WithOnlyHosts names no host to answer")
	}
	if c.auth.authenticate != nil && c.actor != "" {
		panic("admin: WithActor given with WithAuth, whose users are the actors")
	}
	srv := connect.NewServer(c.refuse)
	urdrv1connect.RegisterAdminServiceHandler(srv, adminsvc.New(s, &standalone{store: s, actor: c.actor, engine: engine.New(s)}))
	mux := http.NewServeMux()
	// As urdr's servers do: compressing a small message, such as each
	// event WatchEvents sends, costs more CPU than the bytes it saves.
	connecthttp.Mount(mux, srv, connecthttp.WithCompressMinBytes(1024))
	mux.Handle("/", consoleHandler("/", "standalone"))
	var h http.Handler = mux
	if c.auth.authenticate != nil {
		h = authenticated(mux, c.auth)
	}
	return adminsvc.AllowHosts(h, func(host string) bool {
		return !c.named && adminsvc.Local(host) || adminsvc.Named(host, c.hosts)
	}, "allow it with WithHosts or WithOnlyHosts")
}

// standalone is the application an AdminService reads from its database.
type standalone struct {
	store store.Store
	actor string
	// engine tails the events, listening while a watch runs (listen).
	engine *engine.Engine

	mu       sync.Mutex
	watches  int
	unlisten context.CancelFunc
	listened chan struct{}
}

var _ adminsvc.App = (*standalone)(nil)

// State implements adminsvc.App: folding a stream's events is the
// application's code, which a console reading the database alone does not
// have.
func (a *standalone) State(context.Context, string, string, uint64) (string, string, uint64, error) {
	return "", "", 0, connect.Errorf(connect.CodeUnimplemented, "this AdminService reads the database alone: a stream's state is the application's code, which its admin server has")
}

// Tail implements adminsvc.App, listening for appended events while it runs.
func (a *standalone) Tail(ctx context.Context, cursor store.Cursor, send func(store.Record, store.Cursor) error) error {
	defer a.listen()()
	return a.engine.Tail(ctx, cursor, nil, send)
}

// listen has the engine listen until the returned function is called, on
// one listening connection for every watch at once.
func (a *standalone) listen() (done func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.watches++; a.watches == 1 {
		if a.listened != nil {
			// The last listening must end before another begins, or its end
			// would leave the engine thinking no notices arrive.
			<-a.listened
		}
		ctx, cancel := context.WithCancel(context.Background())
		listened := make(chan struct{})
		a.unlisten, a.listened = cancel, listened
		go func() {
			defer close(listened)
			a.engine.Listen(ctx)
		}()
	}
	return sync.OnceFunc(func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.watches--; a.watches == 0 {
			a.unlisten()
		}
	})
}

// Application implements adminsvc.App: what the application's processes
// recorded, each in the version in use, with when a process last recorded
// it, and leaving out what no process runs any more (inUse). Every stream
// type is readable.
func (a *standalone) Application(ctx context.Context) (*urdrv1.Application, error) {
	entries, err := a.store.Registry(ctx)
	if err != nil {
		return nil, engine.Failure(err)
	}
	entries, version := inUse(entries)
	if err := a.store.RegistryData(ctx, entries); err != nil {
		return nil, engine.Failure(err)
	}
	var b urdrv1.Application_builder
	for _, e := range entries {
		seen := timestamppb.New(e.LastSeenAt)
		switch e.Kind {
		case store.KindStreamType:
			var m urdrv1.StreamType
			if err := proto.Unmarshal(e.Data, &m); err != nil {
				return nil, badEntry(e, err)
			}
			m.SetLastSeenAt(seen)
			m.SetReadable(true)
			b.StreamTypes = append(b.StreamTypes, &m)
		case store.KindUnion:
			var m urdrv1.EventUnion
			if err := proto.Unmarshal(e.Data, &m); err != nil {
				return nil, badEntry(e, err)
			}
			b.Unions = append(b.Unions, &m)
		case store.KindProjection:
			var m urdrv1.Projection
			if err := proto.Unmarshal(e.Data, &m); err != nil {
				return nil, badEntry(e, err)
			}
			m.SetLastSeenAt(seen)
			b.Projections = append(b.Projections, &m)
		case store.KindReactor:
			var m urdrv1.Reactor
			if err := proto.Unmarshal(e.Data, &m); err != nil {
				return nil, badEntry(e, err)
			}
			m.SetLastSeenAt(seen)
			b.Reactors = append(b.Reactors, &m)
		case store.KindCommand:
			var m urdrv1.CommandType
			if err := proto.Unmarshal(e.Data, &m); err != nil {
				return nil, badEntry(e, err)
			}
			b.Commands = append(b.Commands, &m)
		}
	}
	b.Version = version
	return b.Build(), nil
}

func badEntry(e store.RegistryEntry, err error) error {
	return connect.Errorf(connect.CodeInternal, "reading the recorded %s %s: %v", e.Kind, e.Name, err)
}

// Events implements adminsvc.App: the events of every stream type
// recorded, decoded with the union's descriptors recorded.
func (a *standalone) Events(ctx context.Context) (adminsvc.Events, error) {
	app, err := a.Application(ctx)
	if err != nil {
		return nil, err
	}
	d := &decoder{streams: map[string]string{}, unions: map[string]*message{}, commands: map[string]*message{}}
	for _, s := range app.GetStreamTypes() {
		d.streams[s.GetName()] = s.GetUnion()
	}
	for _, u := range app.GetUnions() {
		d.unions[u.GetName()] = newMessage(u.GetName(), u.GetFiles())
	}
	for _, c := range app.GetCommands() {
		d.commands[c.GetName()] = newMessage(c.GetName(), c.GetFiles())
	}
	return d, nil
}

// Resume implements adminsvc.App.
func (a *standalone) Resume(ctx context.Context, projection string) error {
	err := a.store.Resume(ctx, projection, a.Actor(ctx))
	if errors.Is(err, store.ErrNotStopped) {
		return connect.Errorf(connect.CodeFailedPrecondition, "projection %s has not stopped", projection)
	}
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

// SkipFailed implements adminsvc.App.
func (a *standalone) SkipFailed(ctx context.Context, projection string, key store.EventKey) error {
	err := a.store.SkipFailed(ctx, projection, key, a.Actor(ctx))
	switch {
	case errors.Is(err, store.ErrNotFailing) && !key.IsZero():
		return connect.Errorf(connect.CodeFailedPrecondition, "projection %s does not fail on event %s", projection, key)
	case errors.Is(err, store.ErrNotFailing):
		return connect.Errorf(connect.CodeFailedPrecondition, "projection %s does not fail on an event", projection)
	case err != nil:
		return engine.Failure(err)
	}
	return nil
}

// Pause implements adminsvc.App.
func (a *standalone) Pause(ctx context.Context, reactor string) error {
	return adminsvc.PauseError(a.store.Pause(ctx, reactor, a.Actor(ctx)), reactor)
}

// ResumeReactor implements adminsvc.App.
func (a *standalone) ResumeReactor(ctx context.Context, reactor string) error {
	return adminsvc.PauseError(a.store.Unpause(ctx, reactor, a.Actor(ctx)), reactor)
}

// Actor implements adminsvc.App: the user WithAuth authenticated, or
// WithActor's name.
func (a *standalone) Actor(ctx context.Context) string {
	if u, ok := userFrom(ctx); ok {
		return u.Name
	}
	return a.actor
}

// decoder reads events with the descriptors recorded.
type decoder struct {
	// streams are the stream types' unions' names, unions the unions by
	// name, and commands the commands' messages by name.
	streams  map[string]string
	unions   map[string]*message
	commands map[string]*message
}

// message is a message recorded (an event union, a command), with what
// decodes it.
type message struct {
	desc  protoreflect.MessageDescriptor
	types *dynamicpb.Types
}

// newMessage returns what decodes the message named, or nothing when the
// files recorded do not describe it.
func newMessage(name string, set *descriptorpb.FileDescriptorSet) *message {
	files, err := protodesc.NewFiles(set)
	if err != nil {
		return nil
	}
	d, err := files.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return nil
	}
	desc, ok := d.(protoreflect.MessageDescriptor)
	if !ok {
		return nil
	}
	return &message{desc: desc, types: dynamicpb.NewTypes(files)}
}

// Readable implements adminsvc.Events.
func (d *decoder) Readable(streamType string) bool {
	_, ok := d.streams[streamType]
	return ok
}

// Event implements adminsvc.Events: the event as stored, as JSON unless
// the union's descriptors recorded do not decode it.
func (d *decoder) Event(r store.Record) (*urdrv1.AdminEvent, error) {
	name := d.streams[r.Stream.Type]
	e := urdrv1.AdminEvent_builder{Event: adminsvc.EventOf(r, name, r.Data)}
	e.Json = d.unions[name].json(r.Data)
	return e.Build(), nil
}

// Command implements adminsvc.Events: a command of a type recorded, as
// JSON unless its descriptors recorded do not decode it.
func (d *decoder) Command(name string, data []byte) string {
	return d.commands[name].json(data)
}

// json returns the message's data in proto3 JSON, or nothing when m is nil
// or does not decode it.
func (m *message) json(data []byte) string {
	if m == nil {
		return ""
	}
	dm := dynamicpb.NewMessage(m.desc)
	if err := (proto.UnmarshalOptions{Resolver: m.types}).Unmarshal(data, dm); err != nil {
		return ""
	}
	// An Any of a type not recorded fails to marshal: no JSON.
	json, _ := adminsvc.JSON(dm, m.types)
	return json
}

// refuse refuses the RPCs that change the application with WithReadOnly.
// authenticated refuses them to a user who is not an operator.
func (c *config) refuse(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		if c.readOnly && slices.Contains(changes, spec.Procedure) {
			return connect.Errorf(connect.CodePermissionDenied, "the admin server is read-only")
		}
		return next(ctx, spec, stream)
	}
}
