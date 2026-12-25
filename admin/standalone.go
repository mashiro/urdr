// Package admin serves urdr's web console: Console on an application's
// admin server, and Standalone, which operates an application from its
// database alone, without the application's code, serving AdminService
// from what the application recorded there. Serve serves Standalone on an
// address, for a small command of the application's own that opens its
// Cell. The urdr command reaches it with --addr.
package admin

import (
	"context"
	"net/http"
	"slices"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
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

// WithActor sets who the pauses, resumes, skips, handler versions and
// unschedulings are recorded as requested by: a label the operator
// chooses, not a proof of who they are.
func WithActor(name string) Option {
	return func(c *config) { c.actor = name }
}

// WithAuth makes Standalone serve only the requests the auth
// authenticates, the console's files too, and refuse the others. The
// user it authenticates is who the pauses, resumes, skips, handler
// versions and unschedulings are recorded as requested by, and a user who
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
// (pausing, resuming, skipping, setting a handler version and
// unscheduling) with PermissionDenied, to every user.
func WithReadOnly() Option {
	return func(c *config) { c.readOnly = true }
}

// Standalone returns an HTTP handler serving urdr.v1.AdminService over
// Connect for the application registered in the Cell. It reports the
// status, reads the events of every stream type recorded (as stored, since
// upcasting is the application's code) and the scheduled commands, pauses
// and resumes reactors, sets their handler versions, skips failures and
// cancels scheduled commands. It serves the web console at "/"
// (ConsoleHandler). The Cell must be migrated by the application. A WatchEvents stream ends when its request's context does,
// which an http.Server's Shutdown does not end: give the server a
// BaseContext that ends when it shuts down, or Close it after a while.
func Standalone(s urdr.Cell, opts ...Option) http.Handler {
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
	urdrv1connect.RegisterAdminServiceHandler(srv, adminsvc.NewCell(&standalone{cell: s, actor: c.actor}, s))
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
	cell    urdr.Cell
	actor   string
	ledgers adminsvc.LedgerProbe
}

var _ adminsvc.CellApp = (*standalone)(nil)

// State implements adminsvc.Reader: folding a stream's events is the
// application's code, which a console reading the database alone does not
// have.
func (a *standalone) State(context.Context, string, string, uint64) (string, string, uint64, error) {
	return "", "", 0, connect.Errorf(connect.CodeUnimplemented, "this AdminService reads the database alone: a stream's state is the application's code, which its admin server has")
}

// OpenWatch follows operator reads from the requested cut.
func (a *standalone) OpenWatch(ctx context.Context, r *urdrv1.WatchEventsRequest) ([]store.Record, string, adminsvc.Follow, error) {
	tail := celltail.New(a.cell, true, nil)
	records, err := tail.Open(ctx, r.GetCursor(), r.GetLatest())
	return records, tail.Cursor(), tail.Follow, err
}

// CellStatus reads durable state without depending on a running application.
func (a *standalone) CellStatus(ctx context.Context) (*urdrv1.GetStatusResponse, error) {
	app, err := a.Application(ctx)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, r := range app.GetReactors() {
		names = append(names, r.GetName())
	}
	st, err := adminsvc.ReadCellStatus(ctx, a.cell, &a.ledgers, func() ([]adminsvc.Progress, error) {
		ps, err := a.cell.SubscriberProgress(ctx, names)
		if err != nil {
			return nil, err
		}
		out := make([]adminsvc.Progress, len(ps))
		for i, p := range ps {
			out[i] = adminsvc.Progress{Source: p.Source, Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: p.Lag, Paused: p.Paused, Parked: p.Parked, HandlerVersion: p.HandlerVersion, Standing: cellstate.Standing(p.Outstanding)}
			if p.Stopped {
				out[i].Halt(p.Err)
			}
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return st.Message(), nil
}

// Application reads the registrations of recently active application processes.
func (a *standalone) Application(ctx context.Context) (*urdrv1.Application, error) {
	var entries []store.RegistryEntry
	err := cellstate.Walk(ctx, a.cell, 0, "registry/", func(row *urdrv1.StateEntry) error {
		var e store.RegistryEntry
		if err := cellstate.Decode(row, &e); err != nil {
			return err
		}
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		return nil, engine.Failure(err)
	}
	entries, version := inUse(entries)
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
		case store.KindHandlers:
			// Processes compare these among themselves.
		}
	}
	b.Version = version
	return b.Build(), nil
}

func badEntry(e store.RegistryEntry, err error) error {
	return connect.Errorf(connect.CodeInternal, "reading the recorded %s %s: %v", e.Kind, e.Name, err)
}

// Events implements adminsvc.Reader: the events of every stream type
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

// Pause implements adminsvc.Reader.
func (a *standalone) Pause(ctx context.Context, reactor string) error {
	_, err := a.cell.PauseSubscriber(ctx, urdrv1.PauseSubscriberRequest_builder{Subscriber: reactor, Actor: a.Actor(ctx), Paused: true}.Build())
	return err
}

// ResumeReactor implements adminsvc.Reader.
func (a *standalone) ResumeReactor(ctx context.Context, reactor string) error {
	_, err := a.cell.PauseSubscriber(ctx, urdrv1.PauseSubscriberRequest_builder{Subscriber: reactor, Actor: a.Actor(ctx)}.Build())
	return err
}

// SetHandlerVersion implements adminsvc.Reader.
func (a *standalone) SetHandlerVersion(ctx context.Context, reactor string, version uint64) error {
	_, err := a.cell.SetHandlerVersion(ctx, urdrv1.SetHandlerVersionRequest_builder{Subscriber: reactor, HandlerVersion: version, Actor: a.Actor(ctx)}.Build())
	return err
}

// Actor implements adminsvc.Reader: the user WithAuth authenticated, or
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
