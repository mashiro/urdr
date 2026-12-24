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
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// countingCell counts the calls that a command makes, and takes some time for
// each.
type countingCell struct {
	urdr.Cell
	delay                          time.Duration
	identity, lookup, read, commit atomic.Int64
}

func (c *countingCell) Identity(ctx context.Context, r *urdrv1.IdentityRequest) (*urdrv1.IdentityResponse, error) {
	c.identity.Add(1)
	return c.Cell.Identity(ctx, r)
}

func (c *countingCell) LookupDecision(ctx context.Context, r *urdrv1.LookupDecisionRequest) (*urdrv1.LookupDecisionResponse, error) {
	c.lookup.Add(1)
	time.Sleep(c.delay)
	return c.Cell.LookupDecision(ctx, r)
}

func (c *countingCell) LookupAtomic(ctx context.Context, r *urdrv1.LookupAtomicRequest) (*urdrv1.LookupAtomicResponse, error) {
	c.lookup.Add(1)
	time.Sleep(c.delay)
	return c.Cell.LookupAtomic(ctx, r)
}

func (c *countingCell) ReadHistory(ctx context.Context, r *urdrv1.ReadHistoryRequest) (*urdrv1.ReadHistoryResponse, error) {
	c.read.Add(1)
	time.Sleep(c.delay)
	return c.Cell.ReadHistory(ctx, r)
}

func (c *countingCell) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	c.commit.Add(1)
	time.Sleep(c.delay)
	return c.Cell.CommitDecision(ctx, r)
}

func newCountedFixture(t *testing.T, delay time.Duration) (*fixture, *countingCell) {
	t.Helper()
	base := newFixture(t)
	base.migrate(t)
	c := &countingCell{Cell: base.cell, delay: delay}
	return newFixtureFor(base.db, func() urdr.Cell { return c }), c
}

// TestAWaitAloneLooksNothingUpAgain sends requests to one busy stream. Only a
// copy of a request has a reason to look its outcome up a second time.
func TestAWaitAloneLooksNothingUpAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const callers, each = 16, 5
	for _, streams := range []string{"one stream", "two streams"} {
		t.Run(streams, func(t *testing.T) {
			f, c := newCountedFixture(t, 2*time.Millisecond)
			move := newTransfer(f)
			send := func(id string) error {
				if streams == "one stream" {
					r := depositReq("hot", 1)
					r.SetCommandId(id)
					_, err := f.deposit.Execute(ctx, r)
					return err
				}
				r := transferReq("hot", "other", 0)
				r.SetCommandId(id)
				_, err := move.Execute(ctx, r)
				return err
			}
			run := func(id func(caller, n int) string) {
				var wg sync.WaitGroup
				for caller := range callers {
					wg.Go(func() {
						for n := range each {
							if err := send(id(caller, n)); err != nil {
								t.Error(err)
							}
						}
					})
				}
				wg.Wait()
			}
			run(func(caller, n int) string { return fmt.Sprint(caller, "-", n) })
			if n := c.lookup.Load(); n != callers*each {
				t.Errorf("%d different requests took %d lookups, want one each", callers*each, n)
			}
			before := countEvents(t, f.cell)
			run(func(_, n int) string { return fmt.Sprint("same-", n) })
			if got := countEvents(t, f.cell) - before; streams == "one stream" && got != each {
				t.Errorf("%d requests, each sent %d times, wrote %d events", each, callers, got)
			}
		})
	}
}

// TestARequestOfAnOldServerIsNotRun has clients and an application server that
// are newer than what they reach. Nothing may be decided there, not even after
// the time in which the request may be decided.
func TestARequestOfAnOldServerIsNotRun(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newRetainingFixture(t, 10*time.Second)
	f.migrate(t)
	next, oldApp := path(t, "http", f, serveOpen(f.open)), oldServer(t, f)
	saved := prepareOpen(t, next, "a")
	late := prepareOpen(t, next, "late")
	late.GetResend().SetDecideBefore(timestamppb.New(time.Now().Add(-time.Hour)))
	for range 2 {
		for _, r := range []*testv1.OpenRequest{saved, late} {
			if _, err := testv1.NewAccountServiceOpenClient(oldApp.commands).Execute(ctx, r); connect.CodeOf(err) != connect.CodeUnimplemented {
				t.Errorf("an old application server: %v, want Unimplemented", err)
			}
		}
	}
	wantEvents(t, f, 0, "sending to an old application server")

	// An old Cell server decodes the fields that it knows, and hands them to
	// the Cell.
	mux := http.NewServeMux()
	mux.Handle("/", cluster.Handler(f.cell))
	server := connect.NewServer()
	urdrv1connect.RegisterClusterServiceHandler(server, forgetsPrepared{f.cell})
	urdrv1connect.RegisterCellAtomicServiceHandler(server, forgetsPrepared{f.cell})
	oldMux := http.NewServeMux()
	connecthttp.Mount(oldMux, server)
	var old atomic.Value
	old.Store("/Commit")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if method := old.Load().(string); method != "" && strings.Contains(r.URL.Path, method) {
			oldMux.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	cell, err := urdr.Connect(ctx, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	app := newFixtureFor(nil, func() urdr.Cell { return cell })
	move := newTransfer(app)
	pair, err := move.Prepare(ctx, transferReq("x", "y", 0))
	if err != nil {
		t.Fatal(err)
	}
	send := map[string]func() error{
		"one stream":  func() error { _, err := app.open.Execute(ctx, saved); return err },
		"two streams": func() error { _, err := move.Execute(ctx, pair); return err },
	}
	for name, execute := range send {
		if err := execute(); err == nil {
			t.Errorf("an old Cell server decided a prepared request on %s", name)
		}
	}
	wantEvents(t, f, 0, "sending to an old Cell server")
	// A plain request still runs there, and the prepared ones once it is new.
	if _, err := app.deposit.Execute(ctx, depositReq("plain", 1)); err != nil {
		t.Error(err)
	}
	// One that answers a lookup did not check the time of the request. It finds
	// nothing, and that proves nothing.
	old.Store("/Lookup")
	latePair := proto.CloneOf(pair)
	latePair.GetResend().SetDecideBefore(late.GetResend().GetDecideBefore())
	ask := map[string]func() (*urdrv1.Decision, error){
		"one stream":              func() (*urdrv1.Decision, error) { return app.open.Lookup(ctx, saved) },
		"one stream, too late":    func() (*urdrv1.Decision, error) { return app.open.Lookup(ctx, late) },
		"two streams":             func() (*urdrv1.Decision, error) { return move.Lookup(ctx, pair) },
		"two streams, too late":   func() (*urdrv1.Decision, error) { return move.Lookup(ctx, latePair) },
		"one stream, a decision":  func() (*urdrv1.Decision, error) { _, err := app.open.Execute(ctx, saved); return nil, err },
		"two streams, a decision": func() (*urdrv1.Decision, error) { _, err := move.Execute(ctx, pair); return nil, err },
	}
	for name, lookup := range ask {
		if d, err := lookup(); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("an old Cell server on %s: %v, %v; want that the outcome is unknown", name, d, err)
		}
	}
	wantEvents(t, f, 1, "asking an old Cell server")
	old.Store("")
	for name, execute := range send {
		if err := execute(); err != nil {
			t.Errorf("a new Cell server, %s: %v", name, err)
		}
	}
	// What it finds is an outcome all the same.
	old.Store("/Lookup")
	for name, lookup := range map[string]func() (*urdrv1.Decision, error){"one stream": ask["one stream"], "two streams": ask["two streams"]} {
		if d, err := lookup(); err != nil || d == nil {
			t.Errorf("an old Cell server on a decided request on %s: %v, %v", name, d, err)
		}
	}
}

// forgetsPrepared is a Cell behind a server that does not know the fields of a
// prepared request.
type forgetsPrepared struct{ urdr.Cell }

func (c forgetsPrepared) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	return c.Cell.CommitDecision(ctx, withoutPrepared(r))
}

func (c forgetsPrepared) CommitAtomic(ctx context.Context, r *urdrv1.CommitAtomicRequest) (*urdrv1.CommitAtomicResponse, error) {
	var ds []*urdrv1.CommitDecisionRequest
	for _, d := range r.GetDecisions() {
		ds = append(ds, withoutPrepared(d))
	}
	return c.Cell.CommitAtomic(ctx, urdrv1.CommitAtomicRequest_builder{Decisions: ds, Uniques: r.GetUniques()}.Build())
}

func (c forgetsPrepared) LookupDecision(ctx context.Context, r *urdrv1.LookupDecisionRequest) (*urdrv1.LookupDecisionResponse, error) {
	return c.Cell.LookupDecision(ctx, lookupWithoutPrepared(r))
}

func (c forgetsPrepared) LookupAtomic(ctx context.Context, r *urdrv1.LookupAtomicRequest) (*urdrv1.LookupAtomicResponse, error) {
	r = proto.CloneOf(r)
	r.SetFirst(lookupWithoutPrepared(r.GetFirst()))
	return c.Cell.LookupAtomic(ctx, r)
}

func lookupWithoutPrepared(r *urdrv1.LookupDecisionRequest) *urdrv1.LookupDecisionRequest {
	r = proto.CloneOf(r)
	r.SetPrepared(false)
	r.ClearDecideBefore()
	return r
}

func withoutPrepared(r *urdrv1.CommitDecisionRequest) *urdrv1.CommitDecisionRequest {
	r = proto.CloneOf(r)
	r.SetPrepared(false)
	r.SetPreparedCommandId("")
	r.ClearDecideBefore()
	return r
}

// TestAFixedContractTakesOneRoundTrip prepares requests for the contract that a
// process read when it started.
func TestAFixedContractTakesOneRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := newFixture(t)
	cell := &restoredCell{Cell: base.cell}
	counted := &countingCell{Cell: cell}
	f := newFixtureFor(base.db, func() urdr.Cell { return counted })
	f.migrate(t)
	var mu sync.Mutex
	var rpcs []string
	server := path(t, "http", f, serveOpen(f.open), urdr.Middleware(func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			rpcs = append(rpcs, r.URL.Path)
			mu.Unlock()
			h.ServeHTTP(w, r)
		})
	}))
	asking := testv1.NewAccountServiceOpenClient(server.commands)
	contract, err := asking.Contract(ctx, openReq("any", ""))
	if err != nil {
		t.Fatal(err)
	}
	client, err := asking.WithContract(contract)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	rpcs = nil
	mu.Unlock()
	identities, lookups := counted.identity.Load(), counted.lookup.Load()
	for i := range 10 {
		out, err := client.Execute(ctx, openReq(fmt.Sprint("a", i), ""))
		if err != nil || out.GetDecision().GetCommandId() == "" {
			t.Fatal(out, err)
		}
	}
	if want := slices.Repeat([]string{urdrv1connect.CommandServiceExecuteCommandProcedure}, 10); !slices.Equal(rpcs, want) {
		t.Errorf("10 new requests took %q", rpcs)
	}
	if got := counted.identity.Load() - identities; got != 0 {
		t.Errorf("10 new requests asked the Cell for its identity %d times", got)
	}
	if got := counted.lookup.Load() - lookups; got != 10 {
		t.Errorf("10 new requests took %d lookups", got)
	}
	sent, err := client.PrepareFixed(openReq("sent", ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Execute(ctx, sent); err != nil {
		t.Fatal(err)
	}
	unsent, err := client.PrepareFixed(openReq("unsent", ""))
	if err != nil {
		t.Fatal(err)
	}

	// After a restore, nothing changes the contract behind the application's
	// back: neither the client nor a call that asks for the contract now.
	cell.restore("restored")
	events := countEvents(t, base.cell)
	fresh, err := client.Prepare(ctx, openReq("fresh", ""))
	if err != nil || fresh.GetResend().GetEpoch() != "restored" {
		t.Fatalf("Prepare = %v, %v; want the contract of now", fresh.GetResend(), err)
	}
	for range 2 {
		_, err := client.Execute(ctx, openReq("new", ""))
		wantReason(t, err, urdr.ReasonOutcomeUnknown)
		_, err = client.Execute(ctx, unsent)
		wantReason(t, err, urdr.ReasonOutcomeUnknown)
	}
	if out, err := client.Execute(ctx, sent); err != nil || out.GetDecision().GetEpoch() != contract.GetEpoch() {
		t.Errorf("the outcome from before the restore: %v, %v", out, err)
	}
	if n := countEvents(t, base.cell); n != events {
		t.Errorf("the old contract wrote %d events", n-events)
	}
	// The application decides to go on.
	if contract, err = client.Contract(ctx, openReq("any", "")); err != nil {
		t.Fatal(err)
	}
	if client, err = client.WithContract(contract); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Execute(ctx, openReq("new", "")); err != nil {
		t.Error(err)
	}
	if again, err := client.PrepareFixed(unsent); err != nil || !proto.Equal(again, unsent) {
		t.Errorf("the new contract changed a prepared request: %v, %v", again, err)
	}
	if _, err := asking.PrepareFixed(openReq("x", "")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("PrepareFixed without a contract: %v", err)
	}
	contract.SetOperation("another")
	if _, err := asking.WithContract(contract); err == nil {
		t.Error("the contract of another command was taken")
	}
}

// TestAFixedContractHasADeadlineForEachRequest uses one with a server that
// forgets.
func TestAFixedContractHasADeadlineForEachRequest(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newRetainingFixture(t, time.Hour)
	f.migrate(t)
	asking := testv1.NewAccountServiceOpenClient(path(t, "direct", f, serveOpen(f.open)).commands)
	contract, err := asking.Contract(ctx, openReq("any", ""))
	if err != nil {
		t.Fatal(err)
	}
	// The process has run for a long time.
	contract.SetDecideBefore(timestamppb.New(time.Now().Add(-24 * time.Hour)))
	client, err := asking.WithContract(contract)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := client.PrepareFixed(openReq("a", ""))
	if err != nil {
		t.Fatal(err)
	}
	if left := time.Until(saved.GetResend().GetDecideBefore().AsTime()); left < 59*time.Minute || left > time.Hour {
		t.Errorf("a new request may be decided for %v, want an hour", left)
	}
	if _, err := client.Execute(ctx, saved); err != nil {
		t.Error(err)
	}
}

// TestAFixedContractOutlivesTheRetentionItNames has a server that keeps
// outcomes for a shorter time than when the contract was fixed. It refuses the
// new requests of the client for as long as the client keeps the contract.
func TestAFixedContractOutlivesTheRetentionItNames(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newRetainingFixture(t, 10*time.Second)
		f.migrate(t)
		asking := testv1.NewAccountServiceOpenClient(path(t, over, f, serveOpen(f.open)).commands)
		now, err := asking.Contract(ctx, openReq("any", ""))
		if err != nil {
			t.Fatal(err)
		}
		events := 0
		for name, was := range map[string]time.Duration{"forever": 0, "an hour": time.Hour, "less": time.Second} {
			old := proto.CloneOf(now)
			old.ClearDecideBefore()
			old.ClearOutcomeRetention()
			if was > 0 {
				old.SetOutcomeRetention(durationpb.New(was))
			}
			client, err := asking.WithContract(old)
			if err != nil {
				t.Fatal(err)
			}
			for n := range 3 {
				_, err := client.Execute(ctx, openReq(fmt.Sprint(name, n), ""))
				if name == "less" {
					if err != nil {
						t.Errorf("from a contract for %s: %v", name, err)
					}
					events++
					continue
				}
				wantReason(t, err, urdr.ReasonRetentionTooShort)
			}
			// A client with the new contract goes on.
			next, err := asking.WithContract(now)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := next.Execute(ctx, openReq("next "+name, "")); err != nil {
				t.Errorf("a new contract after %s: %v", name, err)
			}
			events++
		}
		wantEvents(t, f, events, "requests with old and new contracts")
	})
}

// TestAFixedRemoteContractSurvivesAStop stops the source with nothing recorded
// after the destination took the request, and restores the destination to a
// state without it. With a contract in its configuration, the source must not
// send the command as a new one.
func TestAFixedRemoteContractSurvivesAStop(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source, base := newFixture(t), newFixture(t)
	cell := &restoredCell{Cell: base.cell}
	destination := newFixtureFor(base.db, func() urdr.Cell { return cell })
	destination.migrate(t)
	commands := &deployedCommands{CommandServiceClient: depositCommands(destination)}
	contract, err := testv1.NewAccountServiceDepositClient(commands).Contract(ctx, depositReq("any", 1))
	if err != nil {
		t.Fatal(err)
	}
	commands.prepared.Store(0)
	var sent atomic.Pointer[testv1.DepositRequest]
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		sent.Store(r)
		return sending[*testv1.DepositRequest, *testv1.DepositResponse](urdrtestv1connect.AccountServiceDepositProcedure, nil, commands)(ctx, r)
	}, commands), urdr.WithRemoteContract(contract))
	delivered := make(chan struct{})
	urdr.React(urdr.NewReactor(source.app, "sender"), source.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if err := remote.SendAccepted(ctx, re, "copy", depositReq("x", 1)); err != nil {
			return err
		}
		close(delivered)
		<-ctx.Done()
		return ctx.Err()
	})
	stopAfterDelivery(t, source, delivered)
	clearSteps(t, source.cell)
	cell.forget = sent.Load().GetCommandId()
	cell.restore("restored")

	next := newFixtureFor(source.db, source.another)
	refused := make(chan error, 1)
	urdr.React(urdr.NewReactor(next.app, "sender"), next.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		_, _, err := remote.Send(ctx, re, "copy", depositReq("x", 1))
		refused <- err
		return skipped(err)
	})
	urdrtest.Run(t, next.app)
	wantReason(t, <-refused, urdr.ReasonOutcomeUnknown)
	urdrtest.Settle(t, next.app)
	if n := countEvents(t, base.cell); n != 1 {
		t.Errorf("the destination has %d events, want 1", n)
	}
	if n := commands.prepared.Load(); n != 0 {
		t.Errorf("the destination was asked for its contract %d times", n)
	}
}

// skipped gives up on an event that could not be sent.
func skipped(err error) error {
	if err == nil {
		return nil
	}
	return urdr.Skip(err)
}

// TestAScheduleKeepsItsStreamsWithoutNamedRules schedules commands whose
// function for the stream has no name. A deployment then changes it.
func TestAScheduleKeepsItsStreamsWithoutNamedRules(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	bind := func(f *fixture, stream func(*testv1.NoopRequest) string) *urdr.Command[Account, *testv1.NoopRequest] {
		later := urdr.NewCommand(f.accounts, stream, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.Deposited_builder{Amount: 7}.AccountEvent()), nil
		})
		urdr.ReactTo(urdr.NewReactor(f.app, "timer", urdr.WithMaxBackoff(20*time.Millisecond)), f.accounts, (*testv1.AccountEvent).GetOpened,
			func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
				return later.Schedule(ctx, r, "later", time.Now(), testv1.NoopRequest_builder{AccountId: "timer"}.Build())
			})
		return later
	}
	first := bind(f, (*testv1.NoopRequest).GetAccountId)
	f.migrate(t)
	if _, err := scheduleNew(ctx, first, "request", time.Now(), testv1.NoopRequest_builder{AccountId: "request"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, openReq("a", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	next := newFixtureFor(f.db, f.another)
	bind(next, func(r *testv1.NoopRequest) string { return "moved-" + r.GetAccountId() })
	nextCtx, stop := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); next.app.Run(nextCtx) }()
	eventually(t, "the changed function refuses the command", func() bool {
		waiting, err := cellstate.Schedules(ctx, f.cell, store.ScheduleFilter{})
		return err == nil && slices.ContainsFunc(waiting, func(s store.Scheduled) bool { return s.Attempts > 0 })
	})
	stop()
	<-ended
	for _, id := range []string{"moved-request", "request"} {
		if got := f.balance(t, id); got != 0 {
			t.Errorf("the changed function moved %d to %s", got, id)
		}
	}
	urdrtest.Run(t, f.app)
	eventually(t, "the function of the schedule runs it", func() bool { return f.balance(t, "request") == 7 })
}

// TestAReactionSchedulesWithoutNamedRules runs one to its end. Its reactor must
// not get stuck on what no retry can change.
func TestAReactionSchedulesWithoutNamedRules(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	later := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.Deposited_builder{Amount: 7}.AccountEvent()), nil
	})
	urdr.ReactTo(urdr.NewReactor(f.app, "timer"), f.accounts, (*testv1.AccountEvent).GetOpened,
		func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
			return later.Schedule(ctx, r, "later", time.Now(), testv1.NoopRequest_builder{AccountId: "late"}.Build())
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.open.Execute(ctx, openReq("a", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the scheduled command runs", func() bool { return f.balance(t, "late") == 7 })
}

// TestAnUndecidedRequestIsDecidedOnceItsTimeIsNear sends one that was prepared
// for a longer retention than the server has now. The refusal does not say
// that the request is over, because it is not.
func TestAnUndecidedRequestIsDecidedOnceItsTimeIsNear(t *testing.T) {
	t.Parallel()
	onPaths(t, func(t *testing.T, over string) {
		ctx := t.Context()
		f := newRetainingFixture(t, 10*time.Second)
		f.migrate(t)
		server := path(t, over, f, serveOpen(f.open))
		client := testv1.NewAccountServiceOpenClient(server.commands)
		saved := prepareOpen(t, server, "a")
		saved.GetResend().SetDecideBefore(timestamppb.New(time.Now().Add(72 * time.Second)))
		_, err := client.Execute(ctx, saved)
		wantReason(t, err, urdr.ReasonRetentionTooShort)
		if d, err := client.Lookup(ctx, saved); d != nil || err != nil {
			t.Errorf("lookup = %v, %v; want no decision yet", d, err)
		}
		wantEvents(t, f, 0, "the refusal")
		eventually(t, "the request is decided", func() bool { _, err = client.Execute(ctx, saved); return err == nil })
		if _, err := client.Execute(ctx, saved); err != nil {
			t.Error(err)
		}
		wantEvents(t, f, 1, "the decision")
	})
}

// TestAnEventFromBeforeTheRetentionIsNotSent lets a new reactor get to an event
// that is older than its destination's retention. No record says whether an
// earlier process sent it, so nothing is run, and an operator can tell why.
func TestAnEventFromBeforeTheRetentionIsNotSent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source, destination := newFixture(t), newRetainingFixture(t, time.Hour)
	destination.migrate(t)
	remote := testv1.NewAccountServiceDepositRemote(depositCommands(destination), urdr.WithRemoteRetention(50*time.Millisecond))
	source.migrate(t)
	if _, err := source.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	next := newFixtureFor(source.db, source.another)
	refused := make(chan error, 2)
	urdr.React(urdr.NewReactor(next.app, "reaction"), next.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		_, _, err := remote.Send(ctx, re, "copy", depositReq("x", 1))
		refused <- err
		return skipped(err)
	})
	urdr.Observe(urdr.NewReactor(next.app, "observer"), next.accounts, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		_, _, err := remote.SendDelivery(ctx, d, "copy", depositReq("x", 1))
		refused <- err
		return skipped(err)
	})
	next.migrate(t)
	urdrtest.Run(t, next.app)
	urdrtest.Settle(t, next.app)
	for range 2 {
		wantReason(t, <-refused, urdr.ReasonResendUndecided)
	}
	wantEvents(t, destination, 0, "an old event")
}
