package urdr_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/urdrtest"
)

// intercepts returns an interceptor that hears of each call when it ends.
func intercepts(ended func(ctx context.Context, procedure string, err error)) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, s connect.ServerStream) error {
			err := next(ctx, spec, s)
			ended(ctx, spec.Procedure, err)
			return err
		}
	}
}

// TestAQuestionIsNeverASuccessOfTheCommand bills in an interceptor of the
// application and in one of an extension, whenever an account was opened.
func TestAQuestionIsNeverASuccessOfTheCommand(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var billed atomic.Int32
	bill := intercepts(func(_ context.Context, procedure string, err error) {
		if err == nil && procedure == urdrtestv1connect.AccountServiceOpenProcedure {
			billed.Add(1)
		}
	})
	f := newFixture(t, urdr.WithExtensions(func(x *urdr.Extender) { x.Interceptors(bill) }))
	f.migrate(t)
	own := connect.NewServer(urdr.NewCommandService(serveOpen(f.open).rpcs...).Interceptor(), bill, bill)
	urdrtestv1connect.RegisterAccountServiceHandler(own, serveOpen(f.open))
	urdr.NewCommandService(serveOpen(f.open).rpcs...).Register(own)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, own)
	for name, server := range map[string]*commandServer{
		"app":        path(t, "http", f, serveOpen(f.open), urdr.Interceptors(bill)),
		"own server": dial(t, mux),
	} {
		billed.Store(0)
		client := testv1.NewAccountServiceOpenClient(server.commands)
		saved := prepareOpen(t, server, name)
		if d, err := client.Lookup(ctx, saved); d != nil || err != nil {
			t.Fatalf("%s: lookup = %v, %v", name, d, err)
		}
		if n := billed.Load(); n != 0 {
			t.Errorf("%s: two questions were billed %d times", name, n)
		}
		if _, err := client.Execute(ctx, saved); err != nil {
			t.Fatal(err)
		}
		if n := billed.Load(); n != 2 {
			t.Errorf("%s: one account was billed %d times by two interceptors, want 2", name, n)
		}
		if d, err := client.Lookup(ctx, saved); d == nil || err != nil || billed.Load() != 2 {
			t.Errorf("%s: lookup = %v, %v after %d bills, want the decision and 2", name, d, err, billed.Load())
		}
		// A rejection is no success either.
		if _, err := client.Execute(ctx, prepareOpen(t, server, name)); err == nil || billed.Load() != 2 {
			t.Errorf("%s: opening again: %v after %d bills", name, err, billed.Load())
		}
	}
	wantEvents(t, f, 2, "two accounts")
}

// TestAnInterceptorCannotAnswerForTheCommand lets one answer or swallow the
// result. The client must not take that for the decision.
func TestAnInterceptorCannotAnswerForTheCommand(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	for name, answer := range map[string]func(next connect.ServerFunc, ctx context.Context, spec connect.Spec, s connect.ServerStream) error{
		"nothing": func(connect.ServerFunc, context.Context, connect.Spec, connect.ServerStream) error { return nil },
		"a response of its own": func(_ connect.ServerFunc, _ context.Context, _ connect.Spec, s connect.ServerStream) error {
			return s.Send(testv1.OpenResponse_builder{AccountId: "cached"}.Build())
		},
		"no error for one": func(next connect.ServerFunc, ctx context.Context, spec connect.Spec, s connect.ServerStream) error {
			_ = next(ctx, spec, s)
			return nil
		},
	} {
		server := path(t, "http", f, serveOpen(f.open), urdr.Interceptors(func(next connect.ServerFunc) connect.ServerFunc {
			return func(ctx context.Context, spec connect.Spec, s connect.ServerStream) error {
				if spec.Procedure != urdrtestv1connect.AccountServiceOpenProcedure {
					return next(ctx, spec, s)
				}
				return answer(next, ctx, spec, s)
			}
		}))
		saved := prepareOpen(t, path(t, "direct", f, serveOpen(f.open)), "a")
		if name == "no error for one" {
			if _, err := f.open.Execute(ctx, openReq("a", "first@example.com")); err != nil {
				t.Fatal(err)
			}
		}
		out, err := testv1.NewAccountServiceOpenClient(server.commands).Execute(ctx, saved)
		if err == nil || connect.CodeOf(err) != connect.CodeUnknown {
			t.Errorf("an interceptor answers with %s: %v, %v; want an unknown outcome", name, out, err)
		}
		// The server says so too, for a client that does not compare.
		if out, err := server.open(ctx, saved); connect.CodeOf(err) != connect.CodeUnknown || err == nil {
			t.Errorf("an interceptor answers with %s: the server returns %v, %v; want an unknown outcome", name, out, err)
		}
	}
	wantEvents(t, f, 1, "the first account")
}

// TestNothingAnswersForACommandUnasked serves commands whose callers are
// checked in a place that a question does not pass: in the handler, by the
// path, and in an extension. Another command is internal. Their decisions must
// stay unknown to everyone.
func TestNothingAnswersForACommandUnasked(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	denied := connect.NewError(connect.CodePermissionDenied, "not yours")
	f := newFixture(t, urdr.WithExtensions(func(x *urdr.Extender) {
		x.Interceptors(func(next connect.ServerFunc) connect.ServerFunc {
			return func(ctx context.Context, spec connect.Spec, s connect.ServerStream) error {
				if spec.Procedure == urdrtestv1connect.AccountServiceTransferProcedure {
					return denied
				}
				return next(ctx, spec, s)
			}
		})
	}))
	f.migrate(t)
	account := &commandServer{open: func(context.Context, *testv1.OpenRequest) (*testv1.OpenResponse, error) { return nil, denied }}
	byPath := urdr.Middleware(func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/urdrtest.v1.AccountService/") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	secret, err := f.open.Prepare(ctx, openReq("secret", "secret@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, secret); err != nil {
		t.Fatal(err)
	}
	internal, err := f.deposit.Prepare(ctx, depositReq("secret", 5))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, internal); err != nil {
		t.Fatal(err)
	}
	// The server lets clients send transfers again, and nothing else.
	move := serveTransfer(newTransfer(f))
	account.transfer = move.transfer
	data, err := proto.Marshal(secret)
	if err != nil {
		t.Fatal(err)
	}
	own := connect.NewServer()
	urdrtestv1connect.RegisterAccountServiceHandler(own, account)
	urdrv1connect.RegisterCommandServiceHandler(own, urdr.NewCommandService(move.rpcs...))
	mux := http.NewServeMux()
	connecthttp.Mount(mux, own)
	for name, server := range map[string]*commandServer{
		"without ServeCommands":     dial(t, f.app.Handler(urdrtestv1connect.ServeAccountService(account), byPath)),
		"with another command":      dial(t, f.app.Handler(urdrtestv1connect.ServeAccountService(account), urdr.ServeCommands(move.rpcs...))),
		"on its own server":         dial(t, mux),
		"in the process":            {commands: urdr.NewCommandService(move.rpcs...)},
		"in the process, with none": {commands: urdr.NewCommandService()},
	} {
		for of, ask := range map[string]func() error{
			"prepare": func() error {
				_, err := testv1.NewAccountServiceOpenClient(server.commands).Prepare(ctx, openReq("secret", "x"))
				return err
			},
			"lookup": func() error {
				_, err := testv1.NewAccountServiceOpenClient(server.commands).Lookup(ctx, secret)
				return err
			},
			"execute": func() error {
				_, err := testv1.NewAccountServiceOpenClient(server.commands).Execute(ctx, secret)
				return err
			},
			"a request of another command": func() error {
				_, err := server.commands.LookupCommand(ctx, urdrv1.LookupCommandRequest_builder{
					Procedure: urdrtestv1connect.AccountServiceTransferProcedure, Operation: "urdrtest.v1.OpenRequest", Request: data,
				}.Build())
				return err
			},
			"an internal command": func() error {
				_, err := testv1.NewAccountServiceDepositClient(server.commands).Lookup(ctx, internal)
				return err
			},
		} {
			if err := ask(); connect.CodeOf(err) != connect.CodeUnimplemented {
				t.Errorf("%s, %s: %v, want Unimplemented", name, of, err)
			}
		}
	}
	wantEvents(t, f, 2, "questions")
}

// TestARefusedCallerLearnsNothing asks about an account of another user that
// was opened, one that was not, and with a wrong guess of the request.
func TestARefusedCallerLearnsNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	next := newFixtureFor(f.db, f.another)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(f.another()), "account")
	open := testv1.NewAccountServiceOpenCommand(accounts, Account.OpenAccount, urdr.WithAuthorization(func(_ context.Context, r *testv1.OpenRequest) *connect.Error {
		if strings.HasPrefix(r.GetAccountId(), "secret") {
			return connect.NewError(connect.CodePermissionDenied, "not yours")
		}
		return nil
	}))
	var forwarded atomic.Int32
	backend := path(t, "http", next, serveOpen(next.open), urdr.Interceptors(intercepts(func(context.Context, string, error) { forwarded.Add(1) })))
	gateway := dial(t, urdr.New(urdrtest.NewCluster()).Handler(
		urdrtestv1connect.ServeAccountService(&commandServer{open: urdr.Forward(backend.open)}),
		urdr.ServeCommands(testv1.ForwardAccountServiceOpen(backend.commands, func(_ context.Context, r *testv1.OpenRequest) *connect.Error {
			if strings.HasPrefix(r.GetAccountId(), "secret") {
				return connect.NewError(connect.CodePermissionDenied, "not yours")
			}
			return nil
		}))))
	decided, err := f.open.Prepare(ctx, openReq("secret", "secret@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, decided); err != nil {
		t.Fatal(err)
	}
	undecided, err := f.open.Prepare(ctx, openReq("secret-2", "secret@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	guess := proto.CloneOf(decided)
	guess.SetEmail("guess@example.com")
	guess.GetResend().SetInputDigest(nil)
	for name, server := range map[string]*commandServer{
		"direct": path(t, "direct", next, serveOpen(open)), "http": path(t, "http", next, serveOpen(open)), "gateway": gateway,
	} {
		client := testv1.NewAccountServiceOpenClient(server.commands)
		var answers []string
		for _, r := range []*testv1.OpenRequest{decided, undecided, guess} {
			for _, ask := range []func() error{
				func() error { _, err := client.Lookup(ctx, r); return err },
				func() error { _, err := client.Execute(ctx, r); return err },
				func() error { _, err := client.Contract(ctx, r); return err },
			} {
				err := ask()
				if _, ok := urdr.DecisionOf(err); ok || connect.CodeOf(err) != connect.CodePermissionDenied || urdr.ReasonOf(err) != "" {
					t.Errorf("%s: %v (%s), want a plain PermissionDenied", name, err, urdr.ReasonOf(err))
				}
				answers = append(answers, fmt.Sprint(err))
			}
		}
		if slices.Sort(answers); len(slices.Compact(answers)) != 1 {
			t.Errorf("%s: the answers differ: %q", name, answers)
		}
	}
	if n := forwarded.Load(); n != 0 {
		t.Errorf("the gateway forwarded %d calls of a refused caller", n)
	}
	wantEvents(t, f, 1, "the refusals")
}

// TestAGatewayThatHasTheCommandToo binds the command that it forwards.
func TestAGatewayThatHasTheCommandToo(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	backend, gateway := newFixture(t), newFixture(t)
	backend.migrate(t)
	gateway.migrate(t)
	behind := path(t, "http", backend, serveOpen(backend.open))
	forward := testv1.ForwardAccountServiceOpen(behind.commands, urdr.AllowEveryone)
	front := dial(t, gateway.app.Handler(urdr.ServeCommands(forward), urdrtestv1connect.ServeAccountService(&commandServer{open: urdr.Forward(behind.open)})))
	client := testv1.NewAccountServiceOpenClient(front.commands)
	saved := prepareOpen(t, front, "a")
	out, err := client.Execute(ctx, saved)
	if err != nil {
		t.Fatal(err)
	}
	if d, err := client.Lookup(ctx, saved); err != nil || !proto.Equal(d, out.GetDecision()) {
		t.Errorf("lookup = %v, %v; want %v", d, err, out.GetDecision())
	}
	wantEvents(t, backend, 1, "one account behind the gateway")
	wantEvents(t, gateway, 0, "one account behind it")

	local := serveOpen(gateway.open)
	for name, serve := range map[string]func(){
		"both for one RPC":        func() { urdr.NewCommandService(local.rpcs[0], forward) },
		"an RPC it does not have": func() { gateway.app.Handler(urdr.ServeCommands(forward)) },
	} {
		if !refused(serve) {
			t.Errorf("a server with %s was made", name)
		}
	}
}

func refused(call func()) (did bool) {
	defer func() { did = recover() != nil }()
	call()
	return false
}

// TestOnlyACommandWithACheckIsServed covers what ServeCommand and
// ForwardCommand refuse when a server is made.
func TestOnlyACommandWithACheckIsServed(t *testing.T) {
	t.Parallel()
	f := accountFixture(nil, nil, urdr.New(urdrtest.NewCluster()))
	accounts := testv1.NewAccountStream[Account](urdr.New(urdrtest.NewCluster()))
	unchecked := testv1.NewAccountServiceOpenCommand(accounts, Account.OpenAccount)
	open := testv1.RespondAccountServiceOpen(f.open)
	commands := urdr.NewCommandService()
	for name, make := range map[string]func(){
		"a command without WithAuthorization": func() { testv1.ServeAccountServiceOpen(unchecked, open) },
		"no command":                          func() { testv1.ServeAccountServiceOpen[Account](nil, open) },
		"no handler":                          func() { testv1.ServeAccountServiceOpen(f.open, nil) },
		"another RPC":                         func() { urdr.ServeCommand(urdrtestv1connect.AccountServiceDepositProcedure, f.open, open) },
		"no RPC":                              func() { urdr.ServeCommand("/none", f.open, open) },
		"a gateway without a check":           func() { testv1.ForwardAccountServiceOpen(commands, nil) },
		"a gateway to nowhere":                func() { testv1.ForwardAccountServiceOpen(nil, urdr.AllowEveryone) },
	} {
		if !refused(make) {
			t.Errorf("%s is served", name)
		}
	}
	testv1.ServeAccountServiceOpen(f.open, open)
}

// completing is a stream whose request an interceptor completes.
type completing struct{ connect.ServerStream }

func (s completing) Receive(into any) error {
	err := s.ServerStream.Receive(into)
	if r, ok := into.(*testv1.OpenRequest); ok {
		r.SetEmail("from-token@example.com")
	}
	return err
}

// TestAChangedRequestIsExplained has an interceptor that takes a field from
// the caller's token. A prepared request is not what was prepared then.
func TestAChangedRequestIsExplained(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	server := path(t, "http", f, serveOpen(f.open), urdr.Interceptors(func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, s connect.ServerStream) error {
			return next(ctx, spec, completing{s})
		}
	}))
	if _, err := server.open(ctx, openReq("plain", "")); err != nil {
		t.Errorf("a request without a resend: %v", err)
	}
	client := testv1.NewAccountServiceOpenClient(server.commands)
	saved := prepareOpen(t, server, "a")
	_, err := client.Execute(ctx, saved)
	wantReason(t, err, urdr.ReasonRequestChanged)
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "interceptor") {
		t.Errorf("%v, want InvalidArgument that names the cause", err)
	}
	if d, err := client.Lookup(ctx, saved); d != nil || err != nil {
		t.Errorf("lookup = %v, %v; want no decision", d, err)
	}
	wantEvents(t, f, 1, "the plain request")

	// The same request is taken once its caller completes it.
	saved, err = client.Prepare(ctx, openReq("a", "from-token@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Execute(ctx, saved); err != nil {
		t.Error(err)
	}
}

// TestAPreparedRequestHasOnePathOnly sends one to the command's own RPC, which
// an older server has too.
func TestAPreparedRequestHasOnePathOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	srv := httptest.NewServer(f.app.Handler(urdrtestv1connect.ServeAccountService(serveOpen(f.open)), urdr.ServeCommands(serveOpen(f.open).rpcs...)))
	t.Cleanup(srv.Close)
	conn := connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))
	rpc, commands := urdrtestv1connect.NewAccountServiceClient(conn), urdrv1connect.NewCommandServiceClient(conn)
	client := testv1.NewAccountServiceOpenClient(commands)
	saved, err := client.Prepare(ctx, openReq("a", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.Open(ctx, saved); connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "ExecuteCommand") {
		t.Errorf("a prepared request to the RPC: %v, want InvalidArgument that names the path", err)
	}
	data, err := proto.Marshal(openReq("b", "b@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := commands.ExecuteCommand(ctx, urdrv1.ExecuteCommandRequest_builder{
		Procedure: urdrtestv1connect.AccountServiceOpenProcedure, Operation: "urdrtest.v1.OpenRequest", Request: data,
	}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("another request to ExecuteCommand: %v, want InvalidArgument", err)
	}
	wantEvents(t, f, 0, "requests on the wrong path")
	if _, err := client.Execute(ctx, saved); err != nil {
		t.Error(err)
	}
}
