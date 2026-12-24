package urdr

import (
	"context"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/store"
)

// adminApp is the App an admin server operates (AdminServer): its
// registrations, the streams of the stream types AdminStreams names, and
// its reactors.
type adminApp struct {
	app     *App
	streams map[string]exposure
}

var _ adminsvc.CellApp = (*adminApp)(nil)

// newAdminService returns the AdminService of the App, reading the streams
// of the stream types it exposes.
func newAdminService(app *App, streams ...Readable) *adminsvc.Service {
	exposed := map[string]exposure{}
	for _, s := range streams {
		x := s.readable()
		app.requireStream(x.typ)
		exposed[x.typ] = x
	}
	a := &adminApp{app: app, streams: exposed}

	return adminsvc.NewCell(a, app.cell)
}

// Application implements adminsvc.CellApp, with the stream types AdminStreams
// names readable.
func (a *adminApp) Application(context.Context) (*urdrv1.Application, error) {
	app := a.app.application()
	for _, s := range app.GetStreamTypes() {
		s.SetReadable(a.Readable(s.GetName()))
	}
	return app, nil
}

// Events implements adminsvc.CellApp: the App reads the events of the stream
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

// Pause implements adminsvc.CellApp.
func (a *adminApp) Pause(ctx context.Context, reactor string) error {
	r, err := a.reactor(reactor)
	if err != nil {
		return err
	}
	return r.Pause(ctx)
}

// ResumeReactor implements adminsvc.CellApp.
func (a *adminApp) ResumeReactor(ctx context.Context, reactor string) error {
	r, err := a.reactor(reactor)
	if err != nil {
		return err
	}
	return r.Resume(ctx)
}

// SetHandlerVersion implements adminsvc.CellApp.
func (a *adminApp) SetHandlerVersion(ctx context.Context, reactor string, version uint64) error {
	r, err := a.reactor(reactor)
	if err != nil {
		return err
	}
	return r.setHandlerVersion(ctx, version)
}

// Actor implements adminsvc.CellApp: who the admin server's interceptors name
// with WithActor.
func (a *adminApp) Actor(ctx context.Context) string {
	return ActorFrom(ctx)
}

// State implements adminsvc.CellApp for the stream types AdminStreams names.
func (a *adminApp) State(ctx context.Context, streamType, id string, version uint64) (string, string, uint64, error) {
	x, ok := a.streams[streamType]
	if !ok {
		return "", "", 0, connect.Errorf(connect.CodeNotFound, "no stream type %q can be read", streamType)
	}
	return x.state(ctx, id, version)
}

func (a *adminApp) reactor(name string) (*Reactor, error) {
	for _, r := range a.app.reactors {
		if r.name == name {
			return r, nil
		}
	}
	return nil, connect.Errorf(connect.CodeNotFound, "no reactor is named %q", name)
}

// OpenWatch uses operator reads, including while an audit blocks delivery.
func (a *adminApp) OpenWatch(ctx context.Context, r *urdrv1.WatchEventsRequest) ([]store.Record, string, adminsvc.Follow, error) {
	t := celltail.New(a.app.cell, true, nil)
	records, err := t.Open(ctx, r.GetCursor(), r.GetLatest())
	if err != nil {
		return nil, "", nil, err
	}
	return records, t.Cursor(), t.Follow, nil
}

// CellStatus includes worker errors as well as durable storage progress.
func (a *adminApp) CellStatus(ctx context.Context) (*urdrv1.GetStatusResponse, error) {
	st, err := a.app.Status(ctx)
	if err != nil {
		return nil, err
	}
	out := urdrv1.GetStatusResponse_builder{Overdue: uint32(st.Overdue)}
	for _, p := range st.Reactors {
		item := urdrv1.Progress_builder{Name: p.Name, TotalEvents: p.TotalEvents, Behind: p.Behind, Lag: durationpb.New(p.Lag), Parked: uint32(p.Parked), Stopped: p.Stopped, Failing: p.Failing, Paused: p.Paused, HandlerVersion: p.HandlerVersion}
		if p.Err != nil {
			item.Error = p.Err.Error()
		}
		if !p.Since.IsZero() {
			item.Since = timestamppb.New(p.Since)
		}
		if !p.UpdatedAt.IsZero() {
			item.UpdatedAt = timestamppb.New(p.UpdatedAt)
		}
		m := item.Build()
		cellstate.Standing(p.Outstanding).Describe(m)
		out.Reactors = append(out.Reactors, m)
	}
	return out.Build(), nil
}
