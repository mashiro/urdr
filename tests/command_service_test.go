package urdr_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellatomic"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/urdrtest"
)

// forgetsResend is the open RPC of a server that does not know about a Resend:
// it was built before the field existed, or its handler copies the fields it
// knows.
func forgetsResend(f *fixture) urdr.Handler[*testv1.OpenRequest, *testv1.OpenResponse] {
	return func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		res, err := f.open.Execute(ctx, testv1.OpenRequest_builder{AccountId: r.GetAccountId(), CommandId: r.GetCommandId(), Email: r.GetEmail()}.Build())
		if err != nil {
			return nil, err
		}
		return testv1.OpenResponse_builder{AccountId: res.ID, Version: res.Version, Token: res.Token}.Build(), nil
	}
}

// oldServer serves only the application's service.
func oldServer(t *testing.T, f *fixture) *commandServer {
	t.Helper()
	server := connect.NewServer()
	urdrtestv1connect.RegisterAccountServiceHandler(server, &commandServer{open: forgetsResend(f)})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	return dial(t, mux)
}

func prepareOpen(t *testing.T, s *commandServer, id string) *testv1.OpenRequest {
	t.Helper()
	req, err := testv1.NewAccountServiceOpenClient(s.commands).Prepare(t.Context(), openReq(id, id+"@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func wantEvents(t *testing.T, f *fixture, want int, after string) {
	t.Helper()
	if got := countEvents(t, f.cell); got != want {
		t.Errorf("%d events after %s, want %d", got, after, want)
	}
}

// TestAnOldServerDecidesNothingItIsAsked asks one that would run any request
// that it gets. The first request, a lookup and an Execute all fail before
// the command is sent.
func TestAnOldServerDecidesNothingItIsAsked(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	saved := prepareOpen(t, path(t, "direct", f, serveOpen(f.open)), "a")

	old := oldServer(t, f)
	client := testv1.NewAccountServiceOpenClient(old.commands)
	for name, ask := range map[string]func() error{
		"prepare": func() error { _, err := client.Prepare(ctx, openReq("b", "b@example.com")); return err },
		"execute": func() error { _, err := client.Execute(ctx, openReq("b", "b@example.com")); return err },
		"lookup":  func() error { _, err := client.Lookup(ctx, saved); return err },
	} {
		if err := ask(); connect.CodeOf(err) != connect.CodeUnimplemented {
			t.Errorf("%s: %v, want Unimplemented", name, err)
		}
	}
	wantEvents(t, f, 0, "asking an old server")
}

// TestAHandlerThatForgetsTheResendRunsNothing serves a handler that drops the
// Resend. Without it, the command would be decided on whatever streams the
// server chooses now.
func TestAHandlerThatForgetsTheResendRunsNothing(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newFixture(t)
		f.migrate(t)
		server := path(t, over, f, serveOpen(f.open, forgetsResend(f)))
		client := testv1.NewAccountServiceOpenClient(server.commands)
		saved := prepareOpen(t, server, "a")
		if d, err := client.Lookup(ctx, saved); d != nil || err != nil {
			t.Fatalf("lookup before the command = %v, %v", d, err)
		}
		wantEvents(t, f, 0, "preparing and looking up")
		_, err := client.Execute(ctx, saved)
		wantReason(t, err, urdr.ReasonRequestChanged)
		if d, err := client.Lookup(ctx, saved); d != nil || err != nil {
			t.Errorf("lookup = %v, %v; want no decision", d, err)
		}
		wantEvents(t, f, 0, "the refusal")
	})
}

// TestARollbackBetweenPreparingAndSending sends a prepared request to an old
// server and, after the server is new again, once more.
func TestARollbackBetweenPreparingAndSending(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	next := path(t, "http", f, serveOpen(f.open))
	old := oldServer(t, f)
	saved := prepareOpen(t, next, "a")
	_, err := testv1.NewAccountServiceOpenClient(old.commands).Execute(ctx, saved)
	if _, ok := urdr.DecisionOf(err); ok || connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("the old server: %v, want Unimplemented", err)
	}
	wantEvents(t, f, 0, "sending to the old server")
	out, err := testv1.NewAccountServiceOpenClient(next.commands).Execute(ctx, saved)
	if err != nil || out.GetAccountId() != "a" {
		t.Fatalf("the new server: %v, %v", out, err)
	}
	wantEvents(t, f, 1, "sending twice")
}

// cannedCommands answers every question with the same messages.
type cannedCommands struct {
	calls   *int
	prepare *urdrv1.PrepareCommandResponse
	lookup  *urdrv1.LookupCommandResponse
}

func (c cannedCommands) PrepareCommand(context.Context, *urdrv1.PrepareCommandRequest) (*urdrv1.PrepareCommandResponse, error) {
	return c.prepare, nil
}

func (c cannedCommands) LookupCommand(context.Context, *urdrv1.LookupCommandRequest) (*urdrv1.LookupCommandResponse, error) {
	return c.lookup, nil
}

func (c cannedCommands) ExecuteCommand(context.Context, *urdrv1.ExecuteCommandRequest) (*urdrv1.ExecuteCommandResponse, error) {
	*c.calls++
	return &urdrv1.ExecuteCommandResponse{}, nil
}

// TestAWrongAnswerIsNoAnswer gets answers that are empty or about another
// command. Nothing is sent, and no request counts as undecided.
func TestAWrongAnswerIsNoAnswer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	server := path(t, "direct", f, serveOpen(f.open))
	client := testv1.NewAccountServiceOpenClient(server.commands)
	saved, other := prepareOpen(t, server, "a"), prepareOpen(t, server, "b")
	accepted, err := client.Execute(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	before := countEvents(t, f.cell)
	calls := 0
	complete := urdrv1.CommandContract_builder{Source: "s", Epoch: "e", Operation: "urdrtest.v1.OpenRequest", TargetRules: "r"}.Build()
	for name, change := range map[string]func(*urdrv1.CommandContract){
		"empty":             func(c *urdrv1.CommandContract) { proto.Reset(c) },
		"another operation": func(c *urdrv1.CommandContract) { c.SetOperation("urdrtest.v1.DepositRequest") },
		"no epoch":          func(c *urdrv1.CommandContract) { c.SetEpoch("") },
		"no rules":          func(c *urdrv1.CommandContract) { c.SetTargetRules("") },
	} {
		contract := proto.CloneOf(complete)
		change(contract)
		wrong := testv1.NewAccountServiceOpenClient(cannedCommands{calls: &calls, prepare: urdrv1.PrepareCommandResponse_builder{Contract: contract}.Build()})
		if _, err := wrong.Execute(ctx, openReq("c", "c@example.com")); connect.CodeOf(err) != connect.CodeFailedPrecondition || calls != 0 {
			t.Errorf("a contract that is %s: %v after %d calls, want FailedPrecondition before the first", name, err, calls)
		}
	}

	r := other.GetResend()
	undecided := urdrv1.UndecidedCommand_builder{Source: r.GetSource(), Epoch: r.GetEpoch(), Operation: r.GetOperation(), CommandId: r.GetCommandId()}.Build()
	for name, answer := range map[string]*urdrv1.LookupCommandResponse{
		"empty":                                 {},
		"the decision of another request":       urdrv1.LookupCommandResponse_builder{Decision: accepted.GetDecision()}.Build(),
		"that another request is undecided":     urdrv1.LookupCommandResponse_builder{Undecided: undecided}.Build(),
		"that some request is undecided":        urdrv1.LookupCommandResponse_builder{Undecided: &urdrv1.UndecidedCommand{}}.Build(),
		"a decision that names nothing but yes": urdrv1.LookupCommandResponse_builder{Decision: urdrv1.Decision_builder{Outcome: urdrv1.Decision_OUTCOME_ACCEPTED}.Build()}.Build(),
	} {
		wrong := testv1.NewAccountServiceOpenClient(cannedCommands{calls: &calls, lookup: answer})
		if d, err := wrong.Lookup(ctx, saved); d != nil || err == nil || connect.CodeOf(err) != connect.CodeUnknown {
			t.Errorf("an answer that is %s: %v, %v; want an unknown outcome", name, d, err)
		}
	}
	wantEvents(t, f, before, "wrong answers")
}

// TestNoFieldOfAResendMakesExecuteALookup sends what a caller may put in the
// Resend by hand to a handler that acts on an accepted command.
func TestNoFieldOfAResendMakesExecuteALookup(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newFixture(t)
		f.migrate(t)
		var shipped atomic.Int32
		server := path(t, over, f, serveOpen(f.open, func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
			res, err := f.open.Execute(ctx, r)
			if err != nil {
				return nil, err
			}
			shipped.Add(1)
			return testv1.OpenResponse_builder{AccountId: res.ID, Decision: res.Decision}.Build(), nil
		}))
		if _, err := f.open.Execute(ctx, openReq("taken", "first@example.com")); err != nil {
			t.Fatal(err)
		}
		rejected := prepareOpen(t, server, "taken")
		if _, err := server.open(ctx, rejected); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("opening twice: %v", err)
		}
		undecided := prepareOpen(t, server, "a")
		before := countEvents(t, f.cell)
		for name, change := range map[string]func(*urdrv1.Resend){
			// lookup_only was a boolean with this number.
			"a former field": func(r *urdrv1.Resend) { r.ProtoReflect().SetUnknown([]byte{7 << 3, 1}) },
			"a later field":  func(r *urdrv1.Resend) { r.ProtoReflect().SetUnknown([]byte{15 << 3, 1}) },
			"no epoch":       func(r *urdrv1.Resend) { r.SetEpoch("") },
			"nothing":        func(r *urdrv1.Resend) { proto.Reset(r) },
		} {
			for of, req := range map[string]*testv1.OpenRequest{"an undecided": undecided, "a rejected": rejected} {
				req = proto.CloneOf(req)
				change(req.GetResend())
				if out, err := server.open(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument || shipped.Load() != 0 {
					t.Errorf("%s request with %s in its resend: %v, %v after %d shipments", of, name, out, err, shipped.Load())
				}
			}
		}
		wantEvents(t, f, before, "refused requests")
	})
}

// TestInterceptorsTellQuestionsFromCommands has an application that counts and
// authorizes commands by their RPC and its request.
func TestInterceptorsTellQuestionsFromCommands(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	var mu sync.Mutex
	var seen []string
	guard := func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			call := spec.Procedure
			if q, ok := urdr.QuestionFrom(ctx); ok {
				call += " about " + q.Procedure + " of " + q.Operation
			}
			mu.Lock()
			seen = append(seen, call)
			mu.Unlock()
			return next(ctx, spec, &guardedStream{stream})
		}
	}
	server := path(t, "http", f, serveOpen(f.open), urdr.Interceptors(guard))
	client := testv1.NewAccountServiceOpenClient(server.commands)
	saved := prepareOpen(t, server, "a")
	if _, err := client.Lookup(ctx, saved); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Execute(ctx, saved); err != nil {
		t.Fatal(err)
	}
	about := " about " + urdrtestv1connect.AccountServiceOpenProcedure + " of urdrtest.v1.OpenRequest"
	if want := []string{
		urdrv1connect.CommandServicePrepareCommandProcedure + about,
		urdrv1connect.CommandServiceLookupCommandProcedure + about,
		urdrtestv1connect.AccountServiceOpenProcedure,
	}; !slices.Equal(seen, want) {
		t.Errorf("the interceptor saw %q, want %q", seen, want)
	}

	secret, err := f.open.Prepare(ctx, openReq("secret", "secret@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, secret); err != nil {
		t.Fatal(err)
	}
	for name, ask := range map[string]func() error{
		"prepare": func() error { _, err := client.Prepare(ctx, openReq("secret", "x@example.com")); return err },
		"lookup":  func() error { _, err := client.Lookup(ctx, secret); return err },
		"execute": func() error { _, err := client.Execute(ctx, secret); return err },
	} {
		if err := ask(); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Errorf("%s of a secret account: %v, want PermissionDenied", name, err)
		}
	}
	// A question cannot name one RPC and carry the request of another.
	data, err := proto.Marshal(secret)
	if err != nil {
		t.Fatal(err)
	}
	for name, q := range map[string]*urdrv1.LookupCommandRequest{
		"another RPC":       urdrv1.LookupCommandRequest_builder{Procedure: urdrtestv1connect.AccountServiceTransferProcedure, Operation: "urdrtest.v1.OpenRequest", Request: data}.Build(),
		"an unknown RPC":    urdrv1.LookupCommandRequest_builder{Procedure: "/none", Operation: "urdrtest.v1.OpenRequest", Request: data}.Build(),
		"another operation": urdrv1.LookupCommandRequest_builder{Procedure: urdrtestv1connect.AccountServiceOpenProcedure, Operation: "urdrtest.v1.NoopRequest", Request: data}.Build(),
		"no operation":      urdrv1.LookupCommandRequest_builder{Procedure: urdrtestv1connect.AccountServiceOpenProcedure, Request: data}.Build(),
	} {
		if out, err := server.commands.LookupCommand(ctx, q); connect.CodeOf(err) != connect.CodeUnimplemented {
			t.Errorf("%s: %v, %v; want Unimplemented", name, out, err)
		}
	}
}

// guardedStream refuses to receive a request about the secret account.
type guardedStream struct{ connect.ServerStream }

func (s *guardedStream) Receive(into any) error {
	if err := s.ServerStream.Receive(into); err != nil {
		return err
	}
	r, ok := into.(*testv1.OpenRequest)
	if q, asks := into.(interface{ GetRequest() []byte }); asks {
		r = new(testv1.OpenRequest)
		ok = proto.Unmarshal(q.GetRequest(), r) == nil
	}
	if ok && r.GetAccountId() == "secret" {
		return connect.NewError(connect.CodePermissionDenied, "a secret account")
	}
	return nil
}

func TestProceduresNameTheCommandService(t *testing.T) {
	t.Parallel()
	f := accountFixture(nil, nil, urdr.New(urdrtest.NewCluster()))
	server := serveOpen(f.open)
	asked := []string{urdrv1connect.CommandServicePrepareCommandProcedure, urdrv1connect.CommandServiceLookupCommandProcedure, urdrv1connect.CommandServiceExecuteCommandProcedure}
	account := urdrtestv1connect.ServeAccountService(server)
	with, without := f.app.Procedures(account, urdr.ServeCommands(server.rpcs...)), f.app.Procedures(account)
	for _, procedure := range asked {
		if !slices.Contains(with, procedure) || slices.Contains(without, procedure) {
			t.Errorf("%s is served for %v and for %v; want only for the one with ServeCommands", procedure, with, without)
		}
	}
}

// changes are what a destination may do between two requests. Each returns the
// command service that the client then reaches.
type change struct {
	name   string
	reason urdr.Reason
	apply  func(d *changingDestination)
}

// changingDestination is an application whose target rules change with a
// deployment and whose database can be restored.
type changingDestination struct {
	*fixture
	cell      *restoredCell
	old, next *commandServer
	commands  *deployedCommands
	deployed  atomic.Bool
	// lose is asked before each response is returned.
	lose func(attempt int32) error
	sent atomic.Int32
}

func newChangingDestination(t *testing.T, over string) *changingDestination {
	t.Helper()
	base := newFixture(t)
	d := &changingDestination{fixture: base, cell: &restoredCell{Cell: base.cell}, lose: func(int32) error { return nil }}
	first := newFixtureFor(base.db, func() urdr.Cell { return d.cell })
	toB := transferTo(first, "v1", (*testv1.TransferRequest).GetToId)
	first.migrate(t)
	second := newFixtureFor(base.db, func() urdr.Cell { return d.cell })
	toBToo := transferTo(second, "v2", (*testv1.TransferRequest).GetToId)
	d.old = path(t, over, first, serveTransfer(toB))
	d.next = path(t, over, second, serveTransfer(toBToo))
	d.commands = &deployedCommands{CommandServiceClient: d.old.commands}
	return d
}

func (d *changingDestination) transfer(ctx context.Context, r *testv1.TransferRequest) (*testv1.TransferResponse, error) {
	server := d.old
	if d.deployed.Load() {
		server = d.next
	}
	out, err := server.transfer(ctx, r)
	if lost := d.lose(d.sent.Add(1)); err == nil && lost != nil {
		return nil, lost
	}
	return out, err
}

func destinationChanges() []change {
	return []change{
		{"deployment", urdr.ReasonTargetRulesChanged, func(d *changingDestination) {
			d.deployed.Store(true)
			d.commands.deploy(d.next.commands)
		}},
		{"restore", urdr.ReasonOutcomeUnknown, func(d *changingDestination) { d.cell.restore("restored") }},
	}
}

// TestARequestAfterAChangeIsPreparedForIt sends new requests to a destination
// that was deployed or restored since the last one. None may be prepared from
// what the client learned before.
func TestARequestAfterAChangeIsPreparedForIt(t *testing.T) {
	t.Parallel()
	for _, change := range destinationChanges() {
		t.Run(change.name, func(t *testing.T) {
			for how := range senders {
				t.Run(how, func(t *testing.T) {
					onPaths(t, func(t *testing.T, over string) {
						d := newChangingDestination(t, over)
						if _, err := d.deposit.Execute(t.Context(), depositReq("a", 100)); err != nil {
							t.Fatal(err)
						}
						send := senders[how](t, d, func(err error) { t.Errorf("a new request failed: %v", err) })
						send("1", 1)
						change.apply(d)
						send("2", 2)
						send("3", 4)
						if got := d.balance(t, "b"); got != 7 {
							t.Errorf("b has %d, want 7", got)
						}
					})
				})
			}
		})
	}
}

// TestASentRequestSurvivesNoChange loses the response of a request and then
// changes the destination. The request must stay what it was, however often
// the destination refuses it, because the refusal does not say that the first
// attempt was not decided.
func TestASentRequestSurvivesNoChange(t *testing.T) {
	t.Parallel()
	for _, change := range destinationChanges() {
		t.Run(change.name, func(t *testing.T) {
			for how := range senders {
				t.Run(how, func(t *testing.T) {
					onPaths(t, func(t *testing.T, over string) {
						d := newChangingDestination(t, over)
						if _, err := d.deposit.Execute(t.Context(), depositReq("a", 100)); err != nil {
							t.Fatal(err)
						}
						var refused atomic.Int32
						d.lose = func(attempt int32) error {
							if attempt > 1 {
								return nil
							}
							// The restore loses the outcome too.
							d.cell.loseOutcomes()
							change.apply(d)
							return errNoResponse
						}
						enough := make(chan struct{})
						senders[how](t, d, func(err error) {
							if reason := urdr.ReasonOf(err); reason == change.reason {
								if refused.Add(1) == 3 {
									close(enough)
								}
							} else if connect.CodeOf(err) != connect.CodeUnavailable {
								t.Errorf("%v, want the reason %q", err, change.reason)
							}
						}, func() { <-enough })("1", 1)
						if got := d.balance(t, "b"); got != 1 {
							t.Errorf("b has %d after %d attempts, want 1", got, d.sent.Load())
						}
						if n := d.commands.prepared.Load(); n != 1 {
							t.Errorf("the request was prepared %d times, want once", n)
						}
					})
				})
			}
		})
	}
}

// senders are the ways to send a transfer from a to b, by the name of the
// API. A sender reports each error to failed. With until, it sends again
// after an error until until returns, and otherwise until it succeeds.
var senders = map[string]func(t *testing.T, d *changingDestination, failed func(error), until ...func()) func(event string, amount int64){
	"CommandClient": func(t *testing.T, d *changingDestination, failed func(error), until ...func()) func(string, int64) {
		client := testv1.NewAccountServiceTransferClient(calling(d.transfer, d.commands))
		return func(_ string, amount int64) {
			req := transferReq("a", "b", amount)
			if len(until) == 0 {
				if _, err := client.Execute(t.Context(), req); err != nil {
					failed(err)
				}
				return
			}
			saved, err := client.Prepare(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			for range 4 {
				_, err := client.Execute(t.Context(), saved)
				if err == nil {
					t.Error("the changed destination took the request")
					return
				}
				failed(err)
			}
			until[0]()
		}
	},
	"Send": func(t *testing.T, d *changingDestination, failed func(error), until ...func()) func(string, int64) {
		remote := testv1.NewAccountServiceTransferRemote(calling(d.transfer, d.commands))
		return senderEvents(t, until, func(source *fixture, r *urdr.Reactor) {
			urdr.React(r, source.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
				_, rejected, err := remote.Send(ctx, re, "move", transferReq("a", "b", re.Event.GetDeposited().GetAmount()))
				if rejected != nil {
					t.Errorf("rejected with %v", rejected)
				}
				if err != nil {
					failed(err)
				}
				return err
			})
		})
	},
	"SendDelivery": func(t *testing.T, d *changingDestination, failed func(error), until ...func()) func(string, int64) {
		remote := testv1.NewAccountServiceTransferRemote(calling(d.transfer, d.commands))
		return senderEvents(t, until, func(source *fixture, r *urdr.Reactor) {
			urdr.Observe(r, source.accounts, func(ctx context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
				_, rejected, err := remote.SendDelivery(ctx, e, "move", transferReq("a", "b", e.Event.GetDeposited().GetAmount()))
				if rejected != nil {
					t.Errorf("rejected with %v", rejected)
				}
				if err != nil {
					failed(err)
				}
				return err
			})
		})
	},
}

// senderEvents runs an application whose reactor sends, and returns what
// stores an event for it and waits until it is sent.
func senderEvents(t *testing.T, until []func(), register func(*fixture, *urdr.Reactor)) func(string, int64) {
	source := newFixture(t)
	register(source, urdr.NewReactor(source.app, "sender", urdr.WithMaxBackoff(20*time.Millisecond)))
	source.migrate(t)
	urdrtest.Run(t, source.app)
	return func(event string, amount int64) {
		if _, err := source.deposit.Execute(t.Context(), depositReq(event, amount)); err != nil {
			t.Fatal(err)
		}
		if len(until) > 0 {
			until[0]()
			return
		}
		urdrtest.Settle(t, source.app)
	}
}

// refusingCell refuses its App once refuse is set, as a Cell does with a
// process from before a restore.
type refusingCell struct {
	urdr.Cell
	refuse atomic.Bool
	asked  atomic.Int32
}

func (c *refusingCell) Identity(ctx context.Context, r *urdrv1.IdentityRequest) (*urdrv1.IdentityResponse, error) {
	c.asked.Add(1)
	if c.refuse.Load() {
		return nil, cellatomic.WithReason(connect.NewError(connect.CodeFailedPrecondition, "the database was restored; open the Cell again"), "DATABASE_RESTORED")
	}
	return c.Cell.Identity(ctx, r)
}

// TestARequestIsPreparedByTheCellAndNotFromMemory lets the App learn its
// Cell's identity. When the Cell then refuses the App, a new request must not
// be prepared for the identity that the App still remembers.
func TestARequestIsPreparedByTheCellAndNotFromMemory(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		base := newFixture(t)
		cell := &refusingCell{Cell: base.cell}
		f := newFixtureFor(base.db, func() urdr.Cell { return cell })
		f.migrate(t)
		server := path(t, over, f, serveOpen(f.open))
		calls := 0
		client := testv1.NewAccountServiceOpenClient(calling(func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
			calls++
			return server.open(ctx, r)
		}, server.commands))
		if _, err := client.Execute(ctx, openReq("a", "a@example.com")); err != nil {
			t.Fatal(err)
		}
		asked := cell.asked.Load()
		prepareOpen(t, server, "b")
		if cell.asked.Load() == asked {
			t.Error("a request was prepared without asking the Cell")
		}

		cell.refuse.Store(true)
		calls = 0
		_, err := client.Execute(ctx, openReq("c", "c@example.com"))
		if urdr.ReasonOf(err) != "DATABASE_RESTORED" || calls != 0 {
			t.Errorf("a new request: %v after %d calls, want the Cell's refusal before the first", err, calls)
		}
		if _, err := f.open.Prepare(ctx, openReq("c", "c@example.com")); urdr.ReasonOf(err) != "DATABASE_RESTORED" {
			t.Errorf("Command.Prepare: %v, want the Cell's refusal", err)
		}
		wantEvents(t, base, 1, "the refusal")
	})
}

// TestAnotherSourceStopsTheApp puts the log of another application behind the
// address of the Cell. The App must not move to it.
func TestAnotherSourceStopsTheApp(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, one := testStore(t)
	_, two := testStore(t)
	right, wrong := one(), two()
	for _, c := range []urdr.Cell{right, wrong} {
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var behind atomic.Pointer[http.Handler]
	connectTo := func(c urdr.Cell) {
		h := cluster.Handler(c)
		behind.Store(&h)
	}
	connectTo(right)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { (*behind.Load()).ServeHTTP(w, r) }))
	t.Cleanup(srv.Close)
	remote, err := urdr.Connect(ctx, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	f := accountFixture(nil, nil, urdr.New(remote))
	if _, err := f.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	if err := f.app.Check(ctx); err != nil {
		t.Fatal(err)
	}
	connectTo(wrong)
	for range 2 {
		_, err = f.deposit.Execute(ctx, depositReq("a", 1))
		wantReason(t, err, urdr.ReasonSourceMismatch)
		_, err = f.open.Prepare(ctx, openReq("b", "b@example.com"))
		wantReason(t, err, urdr.ReasonSourceMismatch)
	}
	if err := f.app.Check(ctx); urdr.ReasonOf(err) != urdr.ReasonSourceMismatch {
		t.Errorf("Check = %v, want the reason", err)
	}
	if n := countEvents(t, wrong); n != 0 {
		t.Errorf("the other application's log has %d events", n)
	}
	// The process recovers when the address is right again. One that is meant
	// for the other application needs a restart.
	connectTo(right)
	if err := f.app.Check(ctx); err != nil {
		t.Errorf("Check on the first source = %v", err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Error(err)
	}
}

// boundServer serves the generated account commands and handles deposits itself.
type boundServer struct {
	testv1.AccountServiceCommands
	testv1.AccountServiceQueries
	deposits atomic.Int32
}

func (s *boundServer) Deposit(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
	s.deposits.Add(1)
	return s.AccountServiceCommands.Deposit(ctx, r)
}

// TestAServiceWithResendRunsItsOwnMethods sends prepared requests to a server
// that names no RPC. One is for the embedded method and one for its own.
func TestAServiceWithResendRunsItsOwnMethods(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	server := &boundServer{AccountServiceCommands: testv1.BindAccountServiceCommands(f.open, f.deposit, f.withdraw, newTransfer(f))}
	f.migrate(t)
	remote := dial(t, f.app.Handler(urdrtestv1connect.ServeAccountServiceWithResend(server)))
	if _, err := testv1.NewAccountServiceOpenClient(remote.commands).Execute(ctx, prepareOpen(t, remote, "a")); err != nil {
		t.Fatal(err)
	}
	deposit := testv1.NewAccountServiceDepositClient(remote.commands)
	saved, err := deposit.Prepare(ctx, depositReq("a", 5))
	if err != nil {
		t.Fatal(err)
	}
	if n := server.deposits.Load(); n != 0 {
		t.Errorf("preparing ran the server's method %d times", n)
	}
	for range 2 {
		if _, err := deposit.Execute(ctx, saved); err != nil {
			t.Fatal(err)
		}
	}
	if n := server.deposits.Load(); n != 2 {
		t.Errorf("the server's method ran %d times for two attempts", n)
	}
	if got := f.balance(t, "a"); got != 5 {
		t.Errorf("balance = %d, want one deposit of 5", got)
	}
}

// TestAServiceWithResendRefusesUncheckedCommands must not tell callers what
// was decided when a command has no authorization, or when Bind did not make
// the commands.
func TestAServiceWithResendRefusesUncheckedCommands(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	other := testv1.NewAccountStream[Account](urdr.New(urdrtest.NewCluster()))
	unchecked := testv1.NewAccountServiceOpenCommand(other, Account.OpenAccount)
	for reason, server := range map[string]*boundServer{
		"needs WithAuthorization": {AccountServiceCommands: testv1.BindAccountServiceCommands(unchecked, f.deposit, f.withdraw, newTransfer(f))},
		"does not come from Bind": {},
	} {
		func() {
			defer func() {
				if got := fmt.Sprint(recover()); !strings.Contains(got, reason) {
					t.Errorf("serving panics with %q, want %q", got, reason)
				}
			}()
			urdrtestv1connect.ServeAccountServiceWithResend(server)
		}()
	}
}
