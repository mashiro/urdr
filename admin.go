package urdr

import (
	"context"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/store"
)

// adminApp is the App an admin server operates (AdminServer): its
// registrations, the streams of the stream types AdminStreams names, and
// its background projections.
type adminApp struct {
	app     *App
	streams map[string]exposure
}

var _ adminsvc.App = (*adminApp)(nil)

// newAdminService returns the AdminService of the App, reading the streams
// of the stream types it exposes.
func newAdminService(app *App, streams ...Readable) *adminsvc.Service {
	exposed := map[string]exposure{}
	for _, s := range streams {
		x := s.readable()
		exposed[x.typ] = x
	}
	return adminsvc.New(app.engine.Store, &adminApp{app: app, streams: exposed})
}

// Application implements adminsvc.App, with the stream types AdminStreams
// names readable.
func (a *adminApp) Application(context.Context) (*urdrv1.Application, error) {
	app := a.app.application()
	for _, s := range app.GetStreamTypes() {
		s.SetReadable(a.Readable(s.GetName()))
	}
	return app, nil
}

// Events implements adminsvc.App: the App reads the events of the stream
// types the admin server exposes, upcast, with their types.
func (a *adminApp) Events(context.Context) (adminsvc.Events, error) {
	return a, nil
}

// Readable implements adminsvc.Events.
func (a *adminApp) Readable(streamType string) bool {
	_, ok := a.streams[streamType]
	return ok
}

// Event implements adminsvc.Events.
func (a *adminApp) Event(r store.Record) (*urdrv1.AdminEvent, error) {
	return a.streams[r.Stream.Type].admin(r), nil
}

// Command implements adminsvc.Events: the commands the App binds that act
// on streams of the types AdminStreams names alone.
func (a *adminApp) Command(name string, data []byte) string {
	c, ok := a.app.commands[name]
	if !ok || slices.ContainsFunc(c.streamTypes, func(t string) bool { return !a.Readable(t) }) {
		return ""
	}
	m := c.msg.New().Interface()
	if err := proto.Unmarshal(data, m); err != nil {
		return ""
	}
	json, _ := adminsvc.JSON(m, nil)
	return json
}

// Resume implements adminsvc.App.
func (a *adminApp) Resume(ctx context.Context, projection string) error {
	for _, bv := range a.app.bgViews {
		if bv.viewName() == projection {
			return bv.resume(ctx, ActorFrom(ctx))
		}
	}
	b, err := a.background(projection)
	if err != nil {
		return err
	}
	return b.Resume(ctx)
}

// SkipFailed implements adminsvc.App.
func (a *adminApp) SkipFailed(ctx context.Context, projection string, key store.EventKey) error {
	for _, bv := range a.app.bgViews {
		if bv.viewName() == projection {
			return bv.skipFailed(ctx, key, ActorFrom(ctx))
		}
	}
	b, err := a.background(projection)
	if err != nil {
		return err
	}
	return b.skipFailed(ctx, key)
}

// Pause implements adminsvc.App.
func (a *adminApp) Pause(ctx context.Context, reactor string) error {
	r, err := a.reactor(reactor)
	if err != nil {
		return err
	}
	return r.Pause(ctx)
}

// ResumeReactor implements adminsvc.App.
func (a *adminApp) ResumeReactor(ctx context.Context, reactor string) error {
	r, err := a.reactor(reactor)
	if err != nil {
		return err
	}
	return r.Resume(ctx)
}

// Actor implements adminsvc.App: who the admin server's interceptors name
// with WithActor.
func (a *adminApp) Actor(ctx context.Context) string {
	return ActorFrom(ctx)
}

// State implements adminsvc.App for the stream types AdminStreams names.
func (a *adminApp) State(ctx context.Context, streamType, id string, version uint64) (string, string, uint64, error) {
	x, ok := a.streams[streamType]
	if !ok {
		return "", "", 0, connect.Errorf(connect.CodeNotFound, "no stream type %q can be read", streamType)
	}
	return x.state(ctx, id, version)
}

// Tail implements adminsvc.App with the App's engine, which Run keeps
// listening.
func (a *adminApp) Tail(ctx context.Context, cursor store.Cursor, send func(store.Record, store.Cursor) error) error {
	return a.app.engine.Tail(ctx, cursor, nil, send)
}

func (a *adminApp) background(name string) (*Background, error) {
	for _, b := range a.app.background {
		if b.name == name {
			return b, nil
		}
	}
	return nil, connect.Errorf(connect.CodeNotFound, "no background projection is named %q", name)
}

func (a *adminApp) reactor(name string) (*Reactor, error) {
	for _, r := range a.app.reactors {
		if r.name == name {
			return r, nil
		}
	}
	return nil, connect.Errorf(connect.CodeNotFound, "no reactor is named %q", name)
}
