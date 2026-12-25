package urdr_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/urdrtest"
)

var errNoResponse = connect.NewError(connect.CodeUnavailable, "the response was lost")

// restoredCell is a Cell whose database was restored when epoch is set: it
// reports and accepts the new epoch, and outcomes keep the one they have.
type restoredCell struct {
	urdr.Cell
	restored atomic.Pointer[string]
	// forget is a command ID whose outcome is gone.
	forget  string
	commits atomic.Int32
	// forgetful is set when the restore removed every outcome.
	forgetful atomic.Bool
}

func (c *restoredCell) restore(epoch string) { c.restored.Store(&epoch) }

func (c *restoredCell) loseOutcomes() { c.forgetful.Store(true) }

func (c *restoredCell) epoch() string {
	if epoch := c.restored.Load(); epoch != nil {
		return *epoch
	}
	return ""
}

func (c *restoredCell) Identity(ctx context.Context, r *urdrv1.IdentityRequest) (*urdrv1.IdentityResponse, error) {
	id, err := c.Cell.Identity(ctx, r)
	if err == nil && c.epoch() != "" {
		id = proto.CloneOf(id)
		id.SetEpoch(c.epoch())
	}
	return id, err
}

func (c *restoredCell) ended(epoch string) error {
	if c.epoch() == "" || epoch == "" || epoch == c.epoch() {
		return nil
	}
	// The Cell's own refusal of an ended epoch.
	_, err := c.Cell.LookupDecision(context.Background(), urdrv1.LookupDecisionRequest_builder{StreamType: "none", StreamId: "none", Command: "none", CommandId: "none", Epoch: "ended"}.Build())
	return err
}

func (c *restoredCell) LookupDecision(ctx context.Context, r *urdrv1.LookupDecisionRequest) (*urdrv1.LookupDecisionResponse, error) {
	pinned := r.GetEpoch()
	r = proto.CloneOf(r)
	if c.epoch() != "" {
		r.SetEpoch("")
	}
	id := r.GetCommandId()
	c.forgotten(r)
	out, err := c.Cell.LookupDecision(ctx, r)
	if err == nil && !out.HasOutcome() {
		if out.GetUndecidedCommandId() != "" {
			out.SetUndecidedCommandId(id)
		}
		err = c.ended(pinned)
	}
	return out, err
}

// forgotten lets the Cell see the forgotten command as one that it never had.
func (c *restoredCell) forgotten(r interface {
	GetCommandId() string
	SetCommandId(string)
}) {
	if c.forget != "" && strings.HasSuffix(r.GetCommandId(), c.forget) {
		r.SetCommandId(r.GetCommandId() + "/again")
	}
}

func (c *restoredCell) LookupAtomic(ctx context.Context, r *urdrv1.LookupAtomicRequest) (*urdrv1.LookupAtomicResponse, error) {
	pinned := r.GetFirst().GetEpoch()
	r = proto.CloneOf(r)
	if c.epoch() != "" {
		r.GetFirst().SetEpoch("")
	}
	out := urdrv1.LookupAtomicResponse_builder{UndecidedCommandId: r.GetFirst().GetCommandId()}.Build()
	var err error
	if c.epoch() == "" || !c.forgetful.Load() {
		out, err = c.Cell.LookupAtomic(ctx, r)
	}
	if err == nil && !out.HasOutcome() {
		err = c.ended(pinned)
	}
	return out, err
}

func (c *restoredCell) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	c.commits.Add(1)
	if err := c.ended(r.GetEpoch()); err != nil {
		return nil, err
	}
	r = proto.CloneOf(r)
	if c.epoch() != "" {
		r.SetEpoch("")
	}
	c.forgotten(r)
	out, err := c.Cell.CommitDecision(ctx, r)
	if err == nil && c.epoch() != "" && !out.GetReplayed() {
		out = proto.CloneOf(out)
		out.SetEpoch(c.epoch())
	}
	return out, err
}

func (c *restoredCell) CommitAtomic(ctx context.Context, r *urdrv1.CommitAtomicRequest) (*urdrv1.CommitAtomicResponse, error) {
	c.commits.Add(1)
	if err := c.ended(r.GetDecisions()[0].GetEpoch()); err != nil {
		return nil, err
	}
	r = proto.CloneOf(r)
	if c.epoch() != "" {
		for _, d := range r.GetDecisions() {
			d.SetEpoch("")
		}
	}
	out, err := c.Cell.CommitAtomic(ctx, r)
	if err == nil && c.epoch() != "" && !out.GetReplayed() {
		out = proto.CloneOf(out)
		out.SetEpoch(c.epoch())
	}
	return out, err
}

// commandServer serves one transfer command and one open command, as one
// deployment of an application does. What path and dial return sends to one: a
// prepared request to its CommandService, and any other to the RPC.
type commandServer struct {
	urdrtestv1connect.UnimplementedAccountServiceHandler
	transfer urdr.Handler[*testv1.TransferRequest, *testv1.TransferResponse]
	open     urdr.Handler[*testv1.OpenRequest, *testv1.OpenResponse]
	// rpcs are those that its CommandService serves, and commands is that.
	rpcs     []urdr.CommandRPC
	commands urdrv1connect.CommandServiceClient
}

// serveOpen returns the server of an open command, with its own handler if
// one is given.
func serveOpen[S any](c *urdr.Command[S, *testv1.OpenRequest], own ...urdr.Handler[*testv1.OpenRequest, *testv1.OpenResponse]) *commandServer {
	handler := urdr.Respond(c, func(res urdr.Result[S]) *testv1.OpenResponse {
		return testv1.OpenResponse_builder{AccountId: res.ID, Version: res.Version, Token: res.Token}.Build()
	})
	if len(own) > 0 {
		handler = own[0]
	}
	return &commandServer{open: handler, rpcs: []urdr.CommandRPC{testv1.ServeAccountServiceOpen(c, handler)}}
}

// serveTransfer is serveOpen for a transfer.
func serveTransfer(c *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest]) *commandServer {
	handler := testv1.RespondAccountServiceTransfer(c)
	return &commandServer{transfer: handler, rpcs: []urdr.CommandRPC{testv1.ServeAccountServiceTransfer(c, handler)}}
}

func (s *commandServer) Transfer(ctx context.Context, r *testv1.TransferRequest) (*testv1.TransferResponse, error) {
	return s.transfer(ctx, r)
}

func (s *commandServer) Open(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
	return s.open(ctx, r)
}

// path is how a client reaches a command: in the process or over HTTP.
func path(t *testing.T, over string, f *fixture, s *commandServer, opts ...urdr.ServeOption) *commandServer {
	t.Helper()
	if over == "direct" {
		return reaching(s.transfer, s.open, urdr.NewCommandService(s.rpcs...))
	}
	opts = append(opts, urdrtestv1connect.ServeAccountService(s), urdr.ServeCommands(s.rpcs...))
	return dial(t, f.app.Handler(opts...))
}

// dial serves handler and returns its clients.
func dial(t *testing.T, handler http.Handler) *commandServer {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	conn := connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))
	client := urdrtestv1connect.NewAccountServiceClient(conn)
	return reaching(client.Transfer, client.Open, urdrv1connect.NewCommandServiceClient(conn))
}

func reaching(transfer urdr.Handler[*testv1.TransferRequest, *testv1.TransferResponse], open urdr.Handler[*testv1.OpenRequest, *testv1.OpenResponse], commands urdrv1connect.CommandServiceClient) *commandServer {
	return &commandServer{
		transfer: sending(urdrtestv1connect.AccountServiceTransferProcedure, transfer, commands),
		open:     sending(urdrtestv1connect.AccountServiceOpenProcedure, open, commands),
		commands: commands,
	}
}

type resendable interface {
	proto.Message
	HasResend() bool
}

// sending returns a call that sends a request as a client does.
func sending[C resendable, R proto.Message](procedure string, plain urdr.Handler[C, R], commands urdrv1connect.CommandServiceClient) urdr.Handler[C, R] {
	return func(ctx context.Context, r C) (R, error) {
		if !r.HasResend() {
			return plain(ctx, r)
		}
		var none R
		data, err := proto.Marshal(r)
		if err != nil {
			return none, err
		}
		out, err := commands.ExecuteCommand(ctx, urdrv1.ExecuteCommandRequest_builder{
			Procedure: procedure, Operation: string(r.ProtoReflect().Descriptor().FullName()), Request: data,
		}.Build())
		if err != nil {
			return none, err
		}
		response := none.ProtoReflect().New().Interface().(R)
		return response, proto.Unmarshal(out.GetResponse(), response)
	}
}

// calling is a CommandService between a client and a server: call gets each
// prepared request, and the server's own service answers questions.
func calling[C, R proto.Message](call func(context.Context, C) (R, error), server urdrv1connect.CommandServiceClient) urdrv1connect.CommandServiceClient {
	return callingCommands[C, R]{server, call}
}

type callingCommands[C, R proto.Message] struct {
	urdrv1connect.CommandServiceClient
	call func(context.Context, C) (R, error)
}

func (c callingCommands[C, R]) ExecuteCommand(ctx context.Context, q *urdrv1.ExecuteCommandRequest) (*urdrv1.ExecuteCommandResponse, error) {
	var none C
	request := none.ProtoReflect().New().Interface().(C)
	if err := proto.Unmarshal(q.GetRequest(), request); err != nil {
		return nil, err
	}
	response, err := c.call(ctx, request)
	if err != nil {
		return nil, err
	}
	data, err := proto.Marshal(response)
	return urdrv1.ExecuteCommandResponse_builder{Response: data}.Build(), err
}

// deployedCommands is the command service of a server that is replaced, and
// counts the requests that it prepared.
type deployedCommands struct {
	urdrv1connect.CommandServiceClient
	mu       sync.Mutex
	prepared atomic.Int32
}

func (c *deployedCommands) deploy(next urdrv1connect.CommandServiceClient) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.CommandServiceClient = next
}

func (c *deployedCommands) now() urdrv1connect.CommandServiceClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.CommandServiceClient
}

func (c *deployedCommands) PrepareCommand(ctx context.Context, r *urdrv1.PrepareCommandRequest) (*urdrv1.PrepareCommandResponse, error) {
	c.prepared.Add(1)
	return c.now().PrepareCommand(ctx, r)
}

func (c *deployedCommands) LookupCommand(ctx context.Context, r *urdrv1.LookupCommandRequest) (*urdrv1.LookupCommandResponse, error) {
	return c.now().LookupCommand(ctx, r)
}

func (c *deployedCommands) ExecuteCommand(ctx context.Context, r *urdrv1.ExecuteCommandRequest) (*urdrv1.ExecuteCommandResponse, error) {
	return c.now().ExecuteCommand(ctx, r)
}

func onPaths(t *testing.T, test func(t *testing.T, over string)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) { t.Parallel(); test(t, over) })
	}
}

func wantReason(t *testing.T, err error, reason urdr.Reason) {
	t.Helper()
	if got := urdr.ReasonOf(err); got != reason {
		t.Fatalf("err = %v with the reason %q, want %q", err, got, reason)
	}
	if d, ok := urdr.DecisionOf(err); ok {
		t.Fatalf("%v proves the decision %v", err, d)
	}
}

// transferTo binds the transfer as a deployment whose rules send the money to
// the account that second returns.
func transferTo(f *fixture, rules string, second func(*testv1.TransferRequest) string, opts ...urdr.CommandOption[*testv1.TransferRequest]) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
	opts = append([]urdr.CommandOption[*testv1.TransferRequest]{
		urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId),
		urdr.WithTargetRules[*testv1.TransferRequest](rules),
		urdr.WithAuthorization(urdr.AllowEveryone[*testv1.TransferRequest]),
	}, opts...)
	return urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, second, transfer, opts...)
}

// TestAResendKeepsItsTargetsAcrossADeployment loses the response of a transfer
// from a to b, and sends it again to a deployment that would send it to c.
func TestAResendKeepsItsTargetsAcrossADeployment(t *testing.T) {
	t.Parallel()
	for _, committed := range []bool{true, false} {
		name := "after commit"
		if !committed {
			name = "before commit"
		}
		t.Run(name, func(t *testing.T) {
			onPaths(t, func(t *testing.T, over string) {
				ctx := t.Context()
				f := newFixture(t)
				toB := transferTo(f, "v1", (*testv1.TransferRequest).GetToId)
				f.migrate(t)
				if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
					t.Fatal(err)
				}
				next := newFixtureFor(f.db, f.another)
				toC := transferTo(next, "v2", func(*testv1.TransferRequest) string { return "c" })

				old := path(t, over, f, serveTransfer(toB))
				deployed := path(t, over, next, serveTransfer(toC))
				target := old
				lose := true
				client := testv1.NewAccountServiceTransferClient(calling(func(ctx context.Context, r *testv1.TransferRequest) (*testv1.TransferResponse, error) {
					if !lose {
						return target.transfer(ctx, r)
					}
					if committed {
						if _, err := target.transfer(ctx, r); err != nil {
							t.Error(err)
						}
					}
					return nil, errNoResponse
				}, old.commands))
				saved, err := client.Prepare(ctx, transferReq("a", "b", 4))
				if err != nil {
					t.Fatal(err)
				}
				if saved.GetCommandId() == "" || saved.GetResend().GetSource() == "" || saved.GetResend().GetEpoch() == "" {
					t.Fatalf("prepared %v without an identity", saved)
				}
				if _, err := client.Execute(ctx, saved); connect.CodeOf(err) != connect.CodeUnavailable {
					t.Fatal(err)
				}

				before := countEvents(t, f.cell)
				target, lose = deployed, false
				_, err = client.Execute(ctx, saved)
				wantReason(t, err, urdr.ReasonTargetRulesChanged)
				if got := countEvents(t, f.cell); got != before || f.balance(t, "c") != 0 {
					t.Fatalf("the refused resend wrote: %d events, want %d", got, before)
				}
				// The old rules still answer it, in the process or a rollback.
				target = old
				out, err := client.Execute(ctx, saved)
				if err != nil {
					t.Fatal(err)
				}
				if f.balance(t, "b") != 4 || out.GetDecision().GetOutcome() != urdrv1.Decision_OUTCOME_ACCEPTED {
					t.Fatalf("balance of b = %d after %v", f.balance(t, "b"), out)
				}
			})
		})
	}
}

// TestAResendWithAnEmptyIDFindsTheSameStream creates an account without
// naming it, and sends the request again after losing the response.
func TestAResendWithAnEmptyIDFindsTheSameStream(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newFixture(t)
		f.migrate(t)
		server := path(t, over, f, serveOpen(f.open))
		var first *testv1.OpenResponse
		client := testv1.NewAccountServiceOpenClient(calling(func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
			out, err := server.open(ctx, r)
			if err == nil && first == nil {
				first = out
				return nil, errNoResponse
			}
			return out, err
		}, server.commands))
		saved, err := client.Prepare(ctx, testv1.OpenRequest_builder{Email: "a@example.com"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Execute(ctx, saved); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatal(err)
		}
		// Another process sends what the first one saved.
		again, err := testv1.NewAccountServiceOpenClient(server.commands).Execute(ctx, saved)
		if err != nil {
			t.Fatal(err)
		}
		if again.GetAccountId() == "" || again.GetAccountId() != first.GetAccountId() || countEvents(t, f.cell) != 1 {
			t.Errorf("opened %q, want %q once", again.GetAccountId(), first.GetAccountId())
		}
		if d := again.GetDecision(); d.GetStreamId() != again.GetAccountId() || d.GetCommandId() != saved.GetCommandId() || len(d.GetVersions()) != 1 {
			t.Errorf("decision %v does not name the stream and command", d)
		}
	})
}

// TestOneCodeForTwoRefusals tells a recorded AlreadyExists from the conflict
// of a unique claim, which is not recorded and can succeed later.
func TestOneCodeForTwoRefusals(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		db, open := testStore(t)
		f := &fixture{db: db, cell: open(), another: open}
		f.app = urdr.New(f.cell)
		f.accounts = testv1.NewAccountStream[Account](f.app)
		urdr.ClaimUnique(urdr.NewUnique(f.app, "email"), f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
			tx.Claim(e.Event.GetOpened().GetEmail())
		})
		create := testv1.NewAccountServiceOpenCommand(f.accounts, Account.OpenAccount, urdr.WithNewStream[*testv1.OpenRequest], urdr.WithAuthorization(urdr.AllowEveryone[*testv1.OpenRequest]))
		f.migrate(t)
		server := path(t, over, f, serveOpen(create))
		client := testv1.NewAccountServiceOpenClient(server.commands)
		prepare := func(id, email string) *testv1.OpenRequest {
			req, err := client.Prepare(ctx, testv1.OpenRequest_builder{AccountId: id, Email: email}.Build())
			if err != nil {
				t.Fatal(err)
			}
			return req
		}
		if _, err := client.Execute(ctx, prepare("a", "one@example.com")); err != nil {
			t.Fatal(err)
		}

		rejected := prepare("a", "two@example.com")
		_, err := client.Execute(ctx, rejected)
		wantCode(t, err, connect.CodeAlreadyExists)
		d, ok := urdr.DecisionOf(err)
		if !ok || d.GetOutcome() != urdrv1.Decision_OUTCOME_REJECTED || d.GetCommandId() != rejected.GetCommandId() {
			t.Fatalf("the rejection proves %v, %v", d, ok)
		}

		conflict := prepare("b", "one@example.com")
		_, err = client.Execute(ctx, conflict)
		wantCode(t, err, connect.CodeAlreadyExists)
		if d, ok := urdr.DecisionOf(err); ok {
			t.Fatalf("the conflict proves %v", d)
		}
		if d, err := client.Lookup(ctx, conflict); err != nil || d != nil {
			t.Fatalf("lookup of the conflict = %v, %v; want no decision", d, err)
		}
		if found, err := client.Lookup(ctx, rejected); err != nil || !proto.Equal(found, d) {
			t.Fatalf("lookup of the rejection = %v, %v; want %v", found, err, d)
		}
	})
}

// TestALookupOfADecisionIsAuthorized asks for a decision of another user.
func TestALookupOfADecisionIsAuthorized(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newFixture(t)
		var denied atomic.Bool
		move := transferTo(f, "v1", (*testv1.TransferRequest).GetToId, urdr.WithAuthorization(func(context.Context, *testv1.TransferRequest) *connect.Error {
			if denied.Load() {
				return connect.NewError(connect.CodePermissionDenied, "not your account")
			}
			return nil
		}))
		f.migrate(t)
		server := path(t, over, f, serveTransfer(move))
		client := testv1.NewAccountServiceTransferClient(server.commands)
		req, err := client.Prepare(ctx, transferReq("a", "b", 0))
		if err != nil {
			t.Fatal(err)
		}
		if d, err := client.Lookup(ctx, req); err != nil || d != nil {
			t.Fatalf("lookup before the command = %v, %v", d, err)
		}
		if _, err := client.Execute(ctx, req); err != nil {
			t.Fatal(err)
		}
		denied.Store(true)
		for name, call := range map[string]func() error{
			"lookup": func() error { _, err := client.Lookup(ctx, req); return err },
			"resend": func() error { _, err := client.Execute(ctx, req); return err },
			"first request of a client": func() error {
				_, err := testv1.NewAccountServiceTransferClient(server.commands).Prepare(ctx, transferReq("a", "b", 1))
				return err
			},
		} {
			err := call()
			if d, ok := urdr.DecisionOf(err); ok || connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Errorf("%s: %v proves %v; want PermissionDenied without a decision", name, err, d)
			}
		}
		denied.Store(false)
		if d, err := client.Lookup(ctx, req); err != nil || d.GetOutcome() != urdrv1.Decision_OUTCOME_ACCEPTED || len(d.GetVersions()) != 2 {
			t.Errorf("lookup = %v, %v", d, err)
		}
	})
}

// TestAResendFromBeforeARestore finds only an outcome that survived it.
func TestAResendFromBeforeARestore(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newFixture(t)
		cell := &restoredCell{Cell: f.cell}
		before := newFixtureFor(f.db, func() urdr.Cell { return cell })
		before.migrate(t)
		server := path(t, over, before, serveOpen(before.open))
		client := testv1.NewAccountServiceOpenClient(server.commands)
		prepare := func(id string) *testv1.OpenRequest {
			t.Helper()
			req, err := client.Prepare(ctx, testv1.OpenRequest_builder{AccountId: id}.Build())
			if err != nil {
				t.Fatal(err)
			}
			return req
		}
		kept, lost, unsent := prepare("kept"), prepare("lost"), prepare("unsent")
		for _, req := range []*testv1.OpenRequest{kept, lost} {
			if _, err := client.Execute(ctx, req); err != nil {
				t.Fatal(err)
			}
		}

		cell.forget = lost.GetCommandId()
		cell.restore("restored")
		commits, events := cell.commits.Load(), countEvents(t, f.cell)
		for name, req := range map[string]*testv1.OpenRequest{"lost": lost, "unsent": unsent} {
			_, err := client.Execute(ctx, req)
			wantReason(t, err, urdr.ReasonOutcomeUnknown)
			if _, err := client.Lookup(ctx, req); urdr.ReasonOf(err) != urdr.ReasonOutcomeUnknown {
				t.Errorf("lookup of %s: %v, want an unknown outcome", name, err)
			}
		}
		out, err := client.Execute(ctx, kept)
		if err != nil || out.GetDecision().GetEpoch() != kept.GetResend().GetEpoch() {
			t.Fatalf("the outcome that survived: %v, %v", out, err)
		}
		if cell.commits.Load() != commits || countEvents(t, f.cell) != events {
			t.Fatal("a request from before the restore was committed again")
		}

		// A request that claims the new epoch does not adopt an outcome of the
		// old one. A new request starts in the new epoch.
		claimed := proto.CloneOf(kept)
		claimed.GetResend().SetEpoch("restored")
		_, err = client.Execute(ctx, claimed)
		wantReason(t, err, urdr.ReasonOutcomeOfOtherEpoch)
		if _, err := client.Execute(ctx, prepare("new")); err != nil {
			t.Fatal(err)
		}
	})
}

// TestADirectCallPinsWhatItWasPreparedFor covers Command.Prepare.
func TestADirectCallPinsWhatItWasPreparedFor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	toB := transferTo(f, "v1", (*testv1.TransferRequest).GetToId)
	f.migrate(t)
	next := newFixtureFor(f.db, f.another)
	toC := transferTo(next, "v2", func(*testv1.TransferRequest) string { return "c" })
	plain := transferReq("a", "b", 0)
	saved, err := toB.Prepare(ctx, plain)
	if err != nil || plain.GetCommandId() != "" || saved.GetCommandId() == "" {
		t.Fatalf("prepared %v from %v: %v", saved, plain, err)
	}
	if d, err := toB.Lookup(ctx, saved); err != nil || d != nil {
		t.Fatalf("lookup before the command = %v, %v", d, err)
	}
	_, err = toC.Execute(ctx, saved)
	wantReason(t, err, urdr.ReasonTargetRulesChanged)
	res, err := toB.Execute(ctx, saved)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := toB.Prepare(ctx, saved); err != nil || !proto.Equal(again, saved) {
		t.Errorf("preparing again changed %v to %v: %v", saved, again, err)
	}
	if d, err := toB.Lookup(ctx, saved); err != nil || !proto.Equal(d, res.Decision) || d.GetStreamId() != "a" {
		t.Errorf("lookup = %v, %v; want %v", d, err, res.Decision)
	}
	for name, change := range map[string]func(*testv1.TransferRequest){
		"another input":     func(r *testv1.TransferRequest) { r.SetAmount(1) },
		"another command":   func(r *testv1.TransferRequest) { r.SetCommandId("other") },
		"another operation": func(r *testv1.TransferRequest) { r.GetResend().SetOperation("other") },
	} {
		changed := proto.CloneOf(saved)
		change(changed)
		_, err := toB.Execute(ctx, changed)
		if _, decided := urdr.DecisionOf(err); decided || connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument without a decision", name, err)
		}
	}
	elsewhere := proto.CloneOf(saved)
	elsewhere.GetResend().SetSource("elsewhere")
	_, err = toB.Execute(ctx, elsewhere)
	wantReason(t, err, urdr.ReasonSourceMismatch)
	if _, err := toB.Lookup(ctx, plain); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("lookup of a request that was not prepared: %v", err)
	}
}

// TestAForeignErrorProvesNoDecision returns errors that claim a decision from
// every place where an application can.
func TestAForeignErrorProvesNoDecision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.open.Execute(ctx, testv1.OpenRequest_builder{AccountId: "a", CommandId: "first"}.Build()); err != nil {
		t.Fatal(err)
	}
	// A genuine rejection of another command.
	_, genuine := f.open.Execute(ctx, testv1.OpenRequest_builder{AccountId: "a", CommandId: "second"}.Build())
	if _, ok := urdr.DecisionOf(genuine); !ok {
		t.Fatalf("%v proves no decision", genuine)
	}

	next := newFixtureFor(f.db, f.another)
	load := urdr.NewCommandWith(next.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(context.Context, *testv1.LimitedDepositRequest) (int, error) { return 0, genuine },
		func(Account, context.Context, *testv1.LimitedDepositRequest, int) ([]*testv1.AccountEvent, error) {
			return nil, nil
		},
		urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	_, err := load.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: "a", CommandId: "third"}.Build())
	if d, ok := urdr.DecisionOf(err); ok || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("load failed with %v and proves %v", err, d)
	}

	// The handler copies the rejection into its own. That one is recorded, and
	// it proves its own command only.
	copied := urdr.NewCommand(next.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return nil, genuine
		},
		urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
	_, err = copied.Execute(ctx, testv1.NoopRequest_builder{AccountId: "a", CommandId: "fourth"}.Build())
	if d, ok := urdr.DecisionOf(err); !ok || d.GetCommandId() != "fourth" {
		t.Errorf("%v proves %v, want the decision of its own command", err, d)
	}

	// A service that hands on the details of an error it got elsewhere.
	var ce *connect.Error
	errors.As(genuine, &ce)
	forged := connect.NewError(ce.Code(), ce.Message())
	for _, detail := range ce.Details() {
		forged = forged.WithDetail(detail)
	}
	server := path(t, "http", next, &commandServer{open: func(context.Context, *testv1.OpenRequest) (*testv1.OpenResponse, error) { return nil, forged }})
	_, err = server.open(ctx, &testv1.OpenRequest{})
	wantCode(t, err, connect.CodeFailedPrecondition)
	errors.As(err, &ce)
	for _, detail := range ce.Details() {
		if detail.Type == "urdr.v1.Decision" {
			t.Error("the server sent a decision that it did not make")
		}
	}
	// Nor does a client adopt one, whatever the server says.
	client := testv1.NewAccountServiceOpenClient(calling(func(context.Context, *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		return nil, forged.WithRemote()
	}, urdr.NewCommandService(serveOpen(f.open).rpcs...)))
	_, err = client.Execute(ctx, testv1.OpenRequest_builder{AccountId: "a"}.Build())
	if d, ok := urdr.DecisionOf(err); ok {
		t.Errorf("the client adopted %v", d)
	}
}

// TestAForwardedDecisionReachesTheClient puts a gateway between the two.
func TestAForwardedDecisionReachesTheClient(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	inner := path(t, "http", f, serveOpen(f.open))
	outer := dial(t, urdr.New(urdrtest.NewCluster()).Handler(
		urdrtestv1connect.ServeAccountService(&commandServer{open: urdr.Forward(inner.open)}),
		urdr.ServeCommands(testv1.ForwardAccountServiceOpen(inner.commands, urdr.AllowEveryone))))
	client := testv1.NewAccountServiceOpenClient(outer.commands)
	if _, err := client.Execute(ctx, testv1.OpenRequest_builder{AccountId: "a"}.Build()); err != nil {
		t.Fatal(err)
	}
	again, err := client.Prepare(ctx, testv1.OpenRequest_builder{AccountId: "a"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if d, err := client.Lookup(ctx, again); d != nil || err != nil {
		t.Fatalf("lookup before the command = %v, %v", d, err)
	}
	_, err = client.Execute(ctx, again)
	d, ok := urdr.DecisionOf(err)
	if !ok || d.GetOutcome() != urdrv1.Decision_OUTCOME_REJECTED || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("%v proves %v, want the rejection", err, d)
	}
	if found, err := client.Lookup(ctx, again); err != nil || !proto.Equal(found, d) {
		t.Fatalf("lookup = %v, %v; want %v", found, err, d)
	}
}

// TestADecisionSurvivesTheErasureOfAStream loses the response of a transfer
// and erases the second stream before the request is sent again.
func TestADecisionSurvivesTheErasureOfAStream(t *testing.T) {
	t.Parallel()
	for _, erased := range []string{"a", "b"} {
		t.Run(erased, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newFixture(t)
			move := newTransfer(f)
			f.migrate(t)
			if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
				t.Fatal(err)
			}
			saved, err := move.Prepare(ctx, transferReq("a", "b", 4))
			if err != nil {
				t.Fatal(err)
			}
			res, err := move.Execute(ctx, saved)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.accounts.Delete(ctx, erased); err != nil {
				t.Fatal(err)
			}
			events := countEvents(t, f.cell)
			_, err = move.Execute(ctx, saved)
			wantReason(t, err, urdr.ReasonStreamDeleted)
			if d, err := move.Lookup(ctx, saved); err != nil || !proto.Equal(d, res.Decision) {
				t.Errorf("lookup = %v, %v; want %v", d, err, res.Decision)
			}
			if got := countEvents(t, f.cell); got != events {
				t.Errorf("%d events, want %d", got, events)
			}
		})
	}
}

// TestALateDeadlineIsNoRejection ends the caller's context after the commit.
func TestALateDeadlineIsNoRejection(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	client := testv1.NewAccountServiceOpenClient(calling(func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		out, err := testv1.RespondAccountServiceOpen(f.open)(ctx, r)
		if err == nil {
			return nil, context.DeadlineExceeded
		}
		return out, err
	}, urdr.NewCommandService(serveOpen(f.open).rpcs...)))
	saved, err := client.Prepare(t.Context(), testv1.OpenRequest_builder{AccountId: "a"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Execute(t.Context(), saved)
	if d, ok := urdr.DecisionOf(err); ok || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v proves %v", err, d)
	}
	if d, err := f.open.Lookup(t.Context(), saved); err != nil || d.GetOutcome() != urdrv1.Decision_OUTCOME_ACCEPTED {
		t.Fatalf("lookup = %v, %v", d, err)
	}
}

var _ urdrv1connect.ClusterServiceClient = (*restoredCell)(nil)

// TestARequestWithAResendNeedsNamedRules binds commands that choose their
// streams with a function of the application.
func TestARequestWithAResendNeedsNamedRules(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	next := newFixtureFor(f.db, f.another)
	bind := func(opts ...urdr.CommandOption[*testv1.TransferRequest]) (refusal any) {
		defer func() { refusal = recover() }()
		urdr.NewCommand2(next.accounts, (*testv1.TransferRequest).GetFromId, next.accounts, func(*testv1.TransferRequest) string { return "c" }, transfer, opts...)
		return nil
	}
	id := urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId)
	if got, ok := bind(id).(string); !ok || !strings.Contains(got, "WithTargetRules") {
		t.Errorf("binding without rules: %v, want a panic that names the option", got)
	}

	// Nothing else needs the name.
	silent := urdr.NewCommand(next.accounts, (*testv1.NoopRequest).GetAccountId, Account.noop)
	if _, err := scheduleNew(t.Context(), silent, "later", time.Now().Add(time.Hour), testv1.NoopRequest_builder{AccountId: "a"}.Build()); err != nil {
		t.Errorf("scheduling without rules: %v", err)
	}
	if _, err := silent.Execute(t.Context(), testv1.NoopRequest_builder{AccountId: "a"}.Build()); err != nil {
		t.Errorf("executing without rules: %v", err)
	}
}

func (a Account) noop(context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
	return nil, nil
}

// TestAPreparedRequestExpiresBeforeItsOutcome sends a request to a server that
// forgets outcomes. The server must stop deciding it before it can forget it.
func TestAPreparedRequestExpiresBeforeItsOutcome(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newRetainingFixture(t, time.Hour)
		f.migrate(t)
		server := path(t, over, f, serveOpen(f.open))
		client := testv1.NewAccountServiceOpenClient(server.commands)
		decided, undecided := prepareOpen(t, server, "a"), prepareOpen(t, server, "b")
		if left := time.Until(decided.GetResend().GetDecideBefore().AsTime()); left < 55*time.Minute || left > 65*time.Minute {
			t.Fatalf("a request may be decided for %v, want an hour", left)
		}
		if _, err := client.Execute(ctx, decided); err != nil {
			t.Fatal(err)
		}
		for _, req := range []*testv1.OpenRequest{decided, undecided} {
			req.GetResend().SetDecideBefore(timestamppb.New(time.Now().Add(-2 * time.Minute)))
		}
		if _, err := client.Execute(ctx, decided); err != nil {
			t.Errorf("a decided request after its time: %v", err)
		}
		if d, err := client.Lookup(ctx, decided); err != nil || d == nil {
			t.Errorf("lookup of a decided request after its time = %v, %v", d, err)
		}
		_, err := client.Execute(ctx, undecided)
		wantReason(t, err, urdr.ReasonResendExpired)
		_, err = client.Lookup(ctx, undecided)
		wantReason(t, err, urdr.ReasonResendExpired)
		// Preparing it again would hide that it may have been decided.
		if again, err := client.Prepare(ctx, undecided); err != nil || !proto.Equal(again, undecided) {
			t.Errorf("an expired request was prepared again: %v, %v", again, err)
		}

		// One from when the server never forgot, and one that asks for longer
		// than it remembers.
		lasting, greedy := prepareOpen(t, server, "c"), prepareOpen(t, server, "d")
		lasting.GetResend().ClearDecideBefore()
		greedy.GetResend().SetDecideBefore(timestamppb.New(time.Now().Add(2 * time.Hour)))
		for _, req := range []*testv1.OpenRequest{lasting, greedy} {
			_, err := client.Execute(ctx, req)
			wantReason(t, err, urdr.ReasonRetentionTooShort)
			if d, err := client.Lookup(ctx, req); d != nil || err != nil {
				t.Errorf("lookup = %v, %v; want no decision yet", d, err)
			}
		}
		wantEvents(t, f, 1, "refused requests")
	})
}
