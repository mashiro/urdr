package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectinprocess"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/httpjson"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
)

type openHandler = urdr.Handler[*testv1.OpenRequest, *testv1.OpenResponse]

// openPaths are the ways in which a request reaches the handler of a command's
// RPC.
func openPaths(t *testing.T, f *fixture, handle openHandler) map[string]openHandler {
	t.Helper()
	server := serveOpen(f.open, handle)
	overHTTP := func(handler http.Handler) openHandler {
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		return urdrtestv1connect.NewAccountServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))).Open
	}
	own := func(interceptors ...connect.ServerInterceptor) http.Handler {
		s := connect.NewServer(interceptors...)
		urdrtestv1connect.RegisterAccountServiceHandler(s, server)
		mux := http.NewServeMux()
		connecthttp.Mount(mux, s)
		return mux
	}
	return map[string]openHandler{
		"in the process":             handle,
		"an app's handler":           overHTTP(f.app.Handler(urdrtestv1connect.ServeAccountService(server), urdr.ServeCommands(server.rpcs...))),
		"without a command service":  overHTTP(f.app.Handler(urdrtestv1connect.ServeAccountService(server))),
		"a server of its own":        overHTTP(own(urdr.NewCommandService(server.rpcs...).Interceptor())),
		"without the interceptor":    overHTTP(own()),
		"plain JSON":                 openJSON(t, handle),
		"the command service's path": testv1.NewAccountServiceOpenClient(path(t, "http", f, server).commands).Execute,
	}
}

// openJSON serves the handler with httpjson.
func openJSON(t *testing.T, handle openHandler) openHandler {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { httpjson.Handle(w, r, handle) }))
	t.Cleanup(srv.Close)
	return func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		body, err := protojson.Marshal(r)
		if err != nil {
			return nil, err
		}
		q, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, strings.NewReader(string(body)))
		if err != nil {
			return nil, err
		}
		q.Header.Set("Content-Type", "application/json")
		res, err := srv.Client().Do(q)
		if err != nil {
			return nil, err
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != http.StatusOK {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "status %d", res.StatusCode)
		}
		return &testv1.OpenResponse{}, nil
	}
}

// TestAHandlerPreparesTheRequestItGot has the handler of a command's RPC
// prepare its request before it executes it, to save it in between.
func TestAHandlerPreparesTheRequestItGot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	handle := func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		saved, err := f.open.Prepare(ctx, r)
		if err != nil {
			return nil, err
		}
		if _, err := f.open.Execute(ctx, saved); err != nil {
			return nil, err
		}
		return testv1.RespondAccountServiceOpen(f.open)(ctx, saved)
	}
	events := 0
	for name, open := range openPaths(t, f, handle) {
		id := strings.ReplaceAll(name, " ", "-")
		req := openReq(id, id+"@example.com")
		req.SetCommandId(id)
		for range 2 {
			_, err := open(ctx, req)
			if name == "without the interceptor" {
				if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "Interceptor") {
					t.Errorf("%s: %v, want InvalidArgument that names the interceptor", name, err)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
		if name != "without the interceptor" {
			events++
		}
		wantEvents(t, f, events, name)
	}
}

// TestAPreparedRequestDoesNotReachThePlainHandler sends one to every path but
// its own. The handlers would run it, or another one in its place.
func TestAPreparedRequestDoesNotReachThePlainHandler(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	saved, err := f.open.Prepare(ctx, openReq("a", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	var reached atomic.Int32
	for name, handle := range map[string]openHandler{
		"passes it on": testv1.RespondAccountServiceOpen(f.open),
		"prepares another": func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
			reached.Add(1)
			plain := openReq("b", "b@example.com")
			plain.SetCommandId(r.GetCommandId())
			other, err := f.open.Prepare(ctx, plain)
			if err != nil {
				return nil, err
			}
			return testv1.RespondAccountServiceOpen(f.open)(ctx, other)
		},
	} {
		for path, open := range openPaths(t, f, handle) {
			if path == "in the process" || path == "the command service's path" {
				continue
			}
			if _, err := open(ctx, saved); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("%s, a handler that %s: %v, want InvalidArgument", path, name, err)
			}
		}
	}
	wantEvents(t, f, 0, "prepared requests on other paths")
	// A server of its own that lacks the interceptor calls the handler.
	if n := reached.Load(); n != 1 {
		t.Errorf("%d handlers were called, want only the one without the interceptor", n)
	}
}

// TestACallInsideACallIsGuardedByItself calls a server without the interceptor
// from the handler of one that has it. The context of the outer call says
// nothing about the inner one.
func TestACallInsideACallIsGuardedByItself(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	saved, err := f.open.Prepare(ctx, openReq("a", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	inner := connect.NewServer()
	urdrtestv1connect.RegisterAccountServiceHandler(inner, serveOpen(f.open))
	next := urdrtestv1connect.NewAccountServiceClient(connect.NewClient(connectinprocess.New(inner)))
	outer := openPaths(t, f, func(ctx context.Context, _ *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		return next.Open(ctx, saved)
	})
	if _, err := outer["an app's handler"](ctx, openReq("b", "b@example.com")); err == nil {
		t.Error("the inner server ran a prepared request that came to the command's own RPC")
	}
	wantEvents(t, f, 0, "a prepared request inside another call")
}

// TestAPreparedRequestRunsNoOtherOfItsKind has the handler of a prepared
// request execute others. One of the same message could be in the place of the
// one that the client sent.
func TestAPreparedRequestRunsNoOtherOfItsKind(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	var other func(ctx context.Context, id string) error
	handle := func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		if err := other(ctx, r.GetAccountId()); err != nil {
			return nil, err
		}
		return testv1.RespondAccountServiceOpen(f.open)(ctx, r)
	}
	paths := openPaths(t, f, handle)
	same := func(prepares bool) func(context.Context, string) error {
		return func(ctx context.Context, id string) error {
			req := openReq("side-"+id, "side-"+id+"@example.com")
			var err error
			if prepares {
				if req, err = f.open.Prepare(ctx, req); err != nil {
					return err
				}
			}
			_, err = f.open.Execute(ctx, req)
			return err
		}
	}
	events := 0
	for name, run := range map[string]func(context.Context, string) error{
		"plain": same(false), "prepared": same(true),
		"another": func(ctx context.Context, id string) error {
			_, err := f.deposit.Execute(ctx, depositReq("side-"+id, 1))
			return err
		},
	} {
		other = run
		_, err := paths["the command service's path"](ctx, openReq("sent-"+name, "sent-"+name+"@example.com"))
		if name == "another" {
			if err != nil {
				t.Errorf("a command of another kind: %v", err)
			}
			events += 2
		} else {
			wantReason(t, err, urdr.ReasonRequestChanged)
		}
		wantEvents(t, f, events, "executing with a side command, "+name)
		// In a plain call the handler may run what it likes.
		if _, err := paths["an app's handler"](ctx, openReq("call-"+name, "call-"+name+"@example.com")); err != nil {
			t.Errorf("a plain call with a side command, %s: %v", name, err)
		}
		events += 2
		wantEvents(t, f, events, "a plain call with a side command, "+name)
	}
}
