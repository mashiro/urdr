package adminsvc_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// quietApp is an application with no stream type to read, whose events
// are tailed from the store.
type quietApp struct {
	adminsvc.CellApp
	cell urdr.Cell
}

func (a quietApp) Events(context.Context) (adminsvc.Events, error) { return a, nil }
func (quietApp) Readable(string) bool                              { return false }
func (quietApp) Event(store.Record) (*urdrv1.AdminEvent, error) {
	panic("no event is readable")
}

func (quietApp) Command(string, []byte) string { return "" }
func (a quietApp) OpenWatch(ctx context.Context, req *urdrv1.WatchEventsRequest) ([]store.Record, string, adminsvc.Follow, error) {
	tail := celltail.New(a.cell, true, nil)
	records, err := tail.Open(ctx, req.GetCursor(), req.GetLatest())
	return records, tail.Cursor(), tail.Follow, err
}

func TestWatchEventsSendsACheckpointWhileQuiet(t *testing.T) {
	adminsvc.SetQuietEvery(t, 50*time.Millisecond)
	s := urdrtest.NewCluster("cart")
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	server := connect.NewServer()
	urdrv1connect.RegisterAdminServiceHandler(server, adminsvc.NewCell(quietApp{cell: s}, s))
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stream, err := client.WatchEvents(ctx, &urdrv1.WatchEventsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	for range 3 {
		res, err := stream.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if res.HasEvent() {
			t.Fatalf("got %v, want a checkpoint", res)
		}
	}
}

func TestWatchEventsIsUnavailableOnceStopped(t *testing.T) {
	t.Parallel()
	s := urdrtest.NewCluster("cart")
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	service := adminsvc.NewCell(quietApp{cell: s}, s)
	service.Stop()
	server := connect.NewServer()
	urdrv1connect.RegisterAdminServiceHandler(server, service)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	client := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	stream, err := client.WatchEvents(t.Context(), &urdrv1.WatchEventsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if _, err := stream.Receive(); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Errorf("got %v, want Unavailable", err)
	}
}
