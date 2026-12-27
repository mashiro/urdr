package urdr_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// wantMissed checks that a command was refused because the release does not know
// an event, and that nothing was decided.
func wantMissed(t *testing.T, err error) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeUnavailable || urdr.ReasonOf(err) != "EVENT_UNKNOWN" {
		t.Errorf("the former release answered %v, and not that it misses an event", err)
	}
	if d, ok := urdr.DecisionOf(err); ok {
		t.Errorf("the refusal has the decision %v", d)
	}
}

// A command decides only on a state with every event of its streams.
func TestADecisionNeedsEveryEventOfItsStreams(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		former := newFormerRelease(open(nil).cell)
		transfer := urdr.NewCommand2(former.accounts, (*testv1.TransferRequest).GetFromId, former.accounts, (*testv1.TransferRequest).GetToId,
			func(_ urdr.Both[oldAccount, oldAccount], _ context.Context, cmd *testv1.TransferRequest) ([]*testv1.FormerAccountEvent, []*testv1.FormerAccountEvent, error) {
				return oldDeposit(0), oldDeposit(cmd.GetAmount()), nil
			})
		// It does not decide on the stream of the event, but on its state.
		noop := urdr.NewCommandWith(former.accounts, (*testv1.NoopRequest).GetAccountId, func(ctx context.Context, _ *testv1.NoopRequest) (oldAccount, error) {
			state, _, err := former.accounts.State(ctx, "a")
			return state, err
		}, func(oldAccount, context.Context, *testv1.NoopRequest, oldAccount) ([]*testv1.FormerAccountEvent, error) {
			return oldDeposit(1), nil
		})
		inside := urdr.NewCommand(former.accounts, (*testv1.WithdrawRequest).GetAccountId, func(_ oldAccount, ctx context.Context, _ *testv1.WithdrawRequest) ([]*testv1.FormerAccountEvent, error) {
			_, _, err := former.accounts.State(ctx, "a")
			return oldDeposit(1), err
		})
		allowed := urdr.NewCommand(former.accounts, (*testv1.OpenRequest).GetAccountId, func(oldAccount, context.Context, *testv1.OpenRequest) ([]*testv1.FormerAccountEvent, error) {
			return oldDeposit(1), nil
		}, urdr.WithAuthorization(func(ctx context.Context, _ *testv1.OpenRequest) *connect.Error {
			_, _, err := former.accounts.State(ctx, "a")
			ce, _ := errors.AsType[*connect.Error](err)
			return ce
		}), urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1"))
		former.start(t)
		if _, err := former.deposit.Execute(ctx, depositReq("b", 1)); err != nil {
			t.Fatal(err)
		}
		now := open(nil)
		storeWithdrawal(t, now, "a", mostMoney)

		_, err := former.deposit.Execute(ctx, depositReq("a", mostMoney))
		wantMissed(t, err)
		_, err = former.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "a", CommandId: "k", Amount: mostMoney}.Build())
		wantMissed(t, err)
		_, err = transfer.Execute(ctx, transferReq("a", "b", 1))
		wantMissed(t, err)
		_, err = transfer.Execute(ctx, transferReq("b", "a", 1))
		wantMissed(t, err)
		_, err = noop.Execute(ctx, testv1.NoopRequest_builder{AccountId: "c"}.Build())
		wantMissed(t, err)

		_, err = inside.Execute(ctx, withdrawReq("c", 1))
		wantMissed(t, err)
		_, err = allowed.Execute(ctx, openWith("c", "", ""))
		wantMissed(t, err)
		// A client in the process finds no other release there.
		client, start := testv1.NewAccountServiceOpenClient(urdr.NewCommandService(serveOpen(allowed).rpcs...)), time.Now()
		_, err = client.Execute(ctx, openWith("c", "", "ada"))
		wantMissed(t, err)
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("the client of the process looked for another release for %v", took)
		}

		// The new release decides the same request, and the former one has its
		// outcome from then on. Other streams are not affected.
		res, err := now.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "a", CommandId: "k", Amount: mostMoney}.Build())
		if err != nil || res.Version != 3 || res.State.Balance != mostMoney {
			t.Fatalf("the new release answered %+v, %v", res, err)
		}
		if again, err := former.deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "a", CommandId: "k", Amount: mostMoney}.Build()); err != nil || again.Version != 3 {
			t.Errorf("the former release repeated the outcome as %+v, %v", again, err)
		}
		if _, err := former.deposit.Execute(ctx, depositReq("b", 1)); err != nil {
			t.Error(err)
		}
		// A query answers with what it knows.
		if state, version, err := former.accounts.State(ctx, "a"); err != nil || version != 3 || state.Balance != 2*mostMoney {
			t.Errorf("the former release reads %+v at %d, %v", state, version, err)
		}
	})
}

// The function of an upcaster can take an event that it does not know for another one.
// The release still sees that it misses the event.
func TestAnUpcasterDoesNotGetAnUnknownEvent(t *testing.T) {
	for name, ignorable := range map[string]bool{"used": false, "ignorable": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
				testUpcasterOfUnknownEvents(t, func() *deployment {
					now := open(nil)
					now.accounts.Upcast("1", func(e *testv1.AccountEvent) *testv1.AccountEvent { return e })
					now.accounts.SnapshotEvery(2, "1")
					if ignorable {
						urdr.Ignorable(now.accounts, (*testv1.AccountEvent).GetWithdrawn)
					}
					return now
				}, ignorable)
			})
		})
	}
}

func testUpcasterOfUnknownEvents(t *testing.T, open func() *deployment, ignorable bool) {
	ctx := awaitCtx(t)
	former := newConvertingRelease(open().cell, func(s *oldStream) { s.SnapshotEvery(2, "1") })
	var deposits atomic.Int64
	urdr.On(urdr.NewAction(former.app, "deposits"), former.accounts, (*testv1.FormerAccountEvent).GetDeposited, "count", func(context.Context, urdr.ActionContext, *testv1.Deposited) error {
		deposits.Add(1)
		return nil
	})
	former.start(t)
	now := open()
	storeWithdrawal(t, now, "a", mostMoney)
	want := int64(1)
	if ignorable {
		for range 2 { // The former release stores a snapshot at 4.
			if _, err := former.deposit.Execute(ctx, depositReq("a", 0)); err != nil {
				t.Fatal(err)
			}
		}
		want = 3
	} else {
		_, err := former.deposit.Execute(ctx, depositReq("a", 0))
		wantMissed(t, err)
	}
	if state, version, err := open().accounts.State(ctx, "a"); err != nil || version != uint64(want)+1 || state.Balance != 0 {
		t.Errorf("the new release reads %+v at %d, %v", state, version, err)
	}
	urdrtest.Run(t, former.app)
	urdrtest.Settle(t, former.app)
	if n := deposits.Load(); n != want {
		t.Errorf("the handler of deposits got %d events, and there are %d", n, want)
	}
}

// slowCommit commits the first command with an event after its client was told that the
// Cell is not available.
type slowCommit struct {
	urdr.Cell
	between func()
	later   func() error
}

func (c *slowCommit) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	if c.between == nil {
		return c.Cell.CommitDecision(ctx, r)
	}
	between := c.between
	c.between, r = nil, proto.CloneOf(r)
	c.later = func() error {
		_, err := c.Cell.CommitDecision(context.WithoutCancel(ctx), r)
		return err
	}
	between()
	return nil, connect.NewError(connect.CodeUnavailable, "the answer is lost")
}

// A command that may have been decided is not refused as one that was not. With a
// command ID, the caller can send it again in any case.
func TestAnUncertainCommandIsNotSentToAnotherRelease(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		for _, id := range []string{"", "k"} {
			slow := &slowCommit{}
			former := newFormerRelease(open(func(c urdr.Cell) urdr.Cell { slow.Cell = c; return slow }).cell)
			other := "other" + id
			deposit := urdr.NewCommand(former.accounts, (*testv1.OpenRequest).GetAccountId, func(_ oldAccount, ctx context.Context, _ *testv1.OpenRequest) ([]*testv1.FormerAccountEvent, error) {
				_, _, err := former.accounts.State(ctx, other)
				return oldDeposit(1), err
			}, urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1"), urdr.WithoutAuthorization)
			former.start(t)
			now := open(nil)
			// Both releases are to have the contract that the late commit needs.
			storeWithdrawal(t, now, "first"+id, 1)
			if _, err := former.deposit.Execute(ctx, depositReq("second"+id, 1)); err != nil {
				t.Fatal(err)
			}
			slow.between = func() { storeWithdrawal(t, now, other, 1) }
			_, err := deposit.Execute(ctx, openWith("b"+id, id, ""))
			if slow.later == nil {
				t.Fatal("nothing was committed")
			}
			if id != "" {
				wantMissed(t, err)
			} else if connect.CodeOf(err) != connect.CodeUnknown || urdr.ReasonOf(err) != "" {
				t.Errorf("the command failed with %v, and not as one whose outcome is unknown", err)
			}
			if err := slow.later(); err != nil {
				t.Fatal(err)
			}
			if id != "" {
				if res, err := deposit.Execute(ctx, openWith("b"+id, id, "")); err != nil || res.Version != 1 {
					t.Errorf("the command sent again has %+v, %v", res, err)
				}
			}
		}
	})
}

// A release does not hand on a state that misses an event, whether that matters
// to its own decisions or not.
func TestNoSnapshotMissesAnEvent(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		every := func(s *oldStream) { s.SnapshotEvery(2, "1") }
		former := newFormerRelease(open(nil).cell, every)
		former.start(t)
		if _, err := former.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		start := func() *deployment {
			now := open(nil)
			now.accounts.SnapshotEvery(2, "1")
			urdr.Ignorable(now.accounts, (*testv1.AccountEvent).GetWithdrawn)
			return now
		}
		now := start()
		if _, err := now.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		for i := range 5 {
			if _, err := former.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
				t.Fatal(i, err)
			}
		}
		// A process without a kept state reads the last snapshot.
		if state, version, err := start().accounts.State(ctx, "a"); err != nil || version != 7 || state.Balance != 5 {
			t.Errorf("the new release reads %+v at %d, %v", state, version, err)
		}
		if _, err := now.deposit.Execute(ctx, depositReq("a", 1)); err != nil { // It stores a snapshot at 8.
			t.Fatal(err)
		}
		if state, version, err := newFormerRelease(open(nil).cell, every).accounts.State(ctx, "a"); err != nil || version != 8 || state.Balance != 7 {
			t.Errorf("the former release reads %+v at %d, %v", state, version, err)
		}
	})
}

// oldLimiter opens accounts by the rows of a list in the former release.
func oldLimiter(r *formerRelease) *urdr.Command[oldAccount, *testv1.OpenRequest] {
	rows := urdr.RowsBy(byEmail(urdr.NewList(r.accounts, "empty", oldAccount.Empty)), (*testv1.OpenRequest).GetEmail)
	return urdr.NewCommandWith(r.accounts, (*testv1.OpenRequest).GetAccountId, rows, oldAccount.OpenOneOf,
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1"), urdr.WithoutAuthorization)
}

// The same for the former release, whose command commits on its own rows.
func TestAnEventBetweenADecisionAndItsCommit(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		meddling := &meddler{}
		former := newFormerRelease(open(func(c urdr.Cell) urdr.Cell { meddling.Cell = c; return meddling }).cell)
		openOld := oldLimiter(former)
		former.start(t)
		if err := ops.PrepareLists(ctx, former.app); err != nil {
			t.Fatal(err)
		}
		now := open(nil)
		meddling.before = func() {
			meddling.before = nil
			storeWithdrawal(t, now, "a", 1)
		}
		_, err := openOld.Execute(ctx, openWith("b", "", "ada"))
		wantMissed(t, err)
		if meddling.before != nil {
			t.Fatal("no withdrawal came between")
		}
	})
}

// historyReads counts the reads of a stream from its start and the snapshots in them.
type historyReads struct {
	urdr.Cell
	whole, snapshots int
}

func (c *historyReads) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	out, err := c.Cell.ReadHistory(ctx, r)
	if err == nil && r.GetAfterVersion() == 0 {
		if out.HasSnapshot() {
			c.snapshots++
		} else {
			c.whole++
		}
	}
	return out, err
}

// A release that has dropped an ignorable event keeps snapshots of its own. Neither
// release uses the ones of the other.
func TestSnapshotsWithoutAnIgnorableEvent(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		now := open(nil)
		now.accounts.SnapshotEvery(2, "1")
		urdr.Ignorable(now.accounts, (*testv1.AccountEvent).GetWithdrawn)
		now.migrate(t)
		storeWithdrawal(t, now, "a", 1) // It stores a snapshot at 2.
		every := func(s *oldStream) { s.SnapshotEvery(2, "1") }
		read := func() (balance int64, whole, snapshots int) {
			t.Helper()
			counts := &historyReads{Cell: open(nil).cell}
			former := newFormerRelease(counts, every)
			former.start(t)
			state, _, err := former.accounts.State(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			return state.Balance, counts.whole, counts.snapshots
		}
		if balance, whole, _ := read(); balance != 1 || whole != 1 {
			t.Errorf("the balance %d after %d reads of the whole stream", balance, whole)
		}
		former := newFormerRelease(open(nil).cell, every)
		former.start(t)
		for range 2 {
			if _, err := former.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
				t.Fatal(err)
			}
		}
		if balance, whole, snapshots := read(); balance != 3 || whole != 0 || snapshots != 1 {
			t.Errorf("the balance %d after %d reads of the whole stream and %d snapshots", balance, whole, snapshots)
		}
		again := open(nil)
		again.accounts.SnapshotEvery(2, "1")
		if state, version, err := again.accounts.State(ctx, "a"); err != nil || version != 4 || state.Balance != 2 {
			t.Errorf("the new release reads %+v at %d, %v", state, version, err)
		}
	})
}

// No row tells the former release of an account that a withdrawal has brought
// into its rows. Before the first one is stored, it goes on.
func TestRowsNeedEveryEventOfTheirStreams(t *testing.T) {
	for name, every := range map[string]uint64{"events": 0, "snapshots": 2} {
		t.Run(name, func(t *testing.T) { testRowsOfUnknownEvents(t, every) })
	}
}

// Both releases have the same version of the state.
func testRowsOfUnknownEvents(t *testing.T, every uint64) {
	t.Parallel()
	rowsOf := func(a *accountStream) *urdr.Index[*accountRow, string] {
		a.SnapshotEvery(every, "1")
		return emptyAccounts(a)
	}
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		must := func(_ any, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		meddling := &meddler{}
		former := newFormerRelease(open(func(c urdr.Cell) urdr.Cell { meddling.Cell = c; return meddling }).cell, func(s *oldStream) { s.SnapshotEvery(every, "1") })
		openOld := oldLimiter(former)
		former.start(t)
		must(nil, ops.PrepareLists(ctx, former.app))
		must(openOld.Execute(ctx, openWith("a0", "", "ada")))

		now := newLimiter(open(nil).cell, rowsOf)
		withdraw := urdr.NewCommand(now.accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw)
		must(nil, now.app.Migrate(ctx))
		must(nil, ops.PrepareLists(ctx, now.app))
		must(now.open.Execute(ctx, openWith("a1", "", "ada")))
		must(now.deposit.Execute(ctx, depositReq("a1", 1)))
		// The new release only reads the event so far.
		must(nil, ops.CheckEmission(ctx, former.app))
		must(openOld.Execute(ctx, openWith("a2", "", "ada")))

		// The first withdrawal comes between the decision and its commit. Until then the
		// new release decides on the rows of the former one, too.
		between := &meddler{}
		beside := newLimiter(open(func(c urdr.Cell) urdr.Cell { between.Cell = c; return between }).cell, rowsOf)
		between.before = func() {
			between.before = nil
			must(withdraw.Execute(ctx, withdrawReq("a1", 1)))
		}
		_, err := beside.open.Execute(ctx, openWith("a3", "", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)
		if between.before != nil {
			t.Fatal("no withdrawal came between")
		}
		_, err = openOld.Execute(ctx, openWith("a3", "", "ada"))
		wantMissed(t, err)
		_, err = openOld.Execute(ctx, openWith("a3", "", "ada"))
		wantMissed(t, err)

		// a0, a1 and a2 are empty. The rows of the former release lack a1.
		_, err = now.open.Execute(ctx, openWith("a3", "", "ada"))
		wantCode(t, err, connect.CodeFailedPrecondition)
		if _, ok := urdr.DecisionOf(err); !ok {
			t.Errorf("the new release did not decide: %v", err)
		}
	})
}

// The release says that the event does not matter to one that does not know it.
func TestAnIgnorableEventHoldsNobodyUp(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		former := newFormerRelease(open(nil).cell)
		openOld := oldLimiter(former)
		former.start(t)
		if err := ops.PrepareLists(ctx, former.app); err != nil {
			t.Fatal(err)
		}
		if _, err := openOld.Execute(ctx, openWith("a", "", "ada")); err != nil {
			t.Fatal(err)
		}
		now := open(nil)
		urdr.Ignorable(now.accounts, (*testv1.AccountEvent).GetWithdrawn)
		storeWithdrawal(t, now, "a", 1)
		if _, err := former.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
			t.Error(err)
		}
		if _, err := openOld.Execute(ctx, openWith("b", "", "ada")); err != nil {
			t.Error(err)
		}
	})
}

// A release that only reads the event is released first.
func TestANewEventIsReleasedInTwoSteps(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		former := newFormerRelease(open(nil).cell)
		former.start(t)
		if _, err := former.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		for range 2 { // The check does not add the event.
			wantCode(t, ops.CheckEmission(ctx, open(nil).app), connect.CodeFailedPrecondition)
		}
		reads := open(nil)
		urdr.ReadsOnly(reads.accounts, (*testv1.AccountEvent).GetWithdrawn)
		if err := ops.CheckEmission(ctx, reads.app); err != nil {
			t.Fatal(err)
		}
		if _, err := reads.withdraw.Execute(ctx, withdrawReq("a", 1)); err == nil {
			t.Error("the release that only reads the event stored one")
		}
		unused := func() bool {
			t.Helper()
			at, err := reads.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range at.GetContract().GetTypes()[0].GetCases() {
				if c.GetName() == "withdrawn" {
					return c.GetUnused()
				}
			}
			t.Fatal("the contract does not have the event")
			return false
		}
		if !unused() {
			t.Error("the contract does not say that nobody has stored the event")
		}
		// The first step is not over while a process of the former release runs.
		stores := open(nil)
		if err := ops.CheckEmission(ctx, stores.app); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "1 running processes") {
			t.Errorf("the check says %v while a process does not know the event", err)
		}
		if err := former.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := ops.CheckEmission(ctx, stores.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.CheckEmission(ctx, former.app); err != nil {
			t.Error("before anybody has stored the event:", err)
		}
		if _, err := stores.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
			t.Fatal(err)
		}
		// The same after the event was stored, such as by the first process of a release.
		again := newFormerRelease(open(nil).cell)
		if _, err := again.deposit.Execute(ctx, depositReq("b", 1)); err != nil {
			t.Fatal(err)
		}
		wantCode(t, ops.CheckEmission(ctx, stores.app), connect.CodeFailedPrecondition)
		if err := again.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := ops.CheckEmission(ctx, stores.app); err != nil {
			t.Error(err)
		}
		// Going back to it would refuse commands, as would a later release that has
		// dropped the event.
		wantCode(t, ops.CheckEmission(ctx, former.app), connect.CodeFailedPrecondition)
		if unused() {
			t.Error("the contract says that nobody has stored the event")
		}
		if res, err := reads.deposit.Execute(ctx, depositReq("a", 3)); err != nil || res.State.Balance != 3 {
			t.Errorf("the release that reads the event decided %+v, %v", res, err)
		}
		drops := open(nil)
		urdr.Ignorable(drops.accounts, (*testv1.AccountEvent).GetWithdrawn)
		if err := ops.CheckEmission(ctx, drops.app); err != nil {
			t.Fatal(err)
		}
		if err := ops.CheckEmission(ctx, former.app); err != nil {
			t.Error("after a release has made it ignorable:", err)
		}
	})
}

// balance passes every connection on to one of the servers. A client that keeps
// its connection stays with that one.
func balance(t *testing.T, servers []string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			from, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = from.Close() }()
				to, err := net.Dial("tcp", servers[rand.N(len(servers))])
				if err != nil {
					return
				}
				defer func() { _ = to.Close() }()
				go func() {
					_, _ = io.Copy(to, from)
					_ = to.Close()
				}()
				_, _ = io.Copy(from, to)
			}()
		}
	}()
	return l.Addr().String()
}

// In a deployment, a client of the generated code finds the one server that knows
// the event, also when it keeps its connections.
func TestAClientFindsTheReleaseThatKnowsTheEvent(t *testing.T) {
	for _, protocol := range []string{"http1", "http2"} {
		t.Run(protocol, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			db, another := testStore(t)
			former := newFormerRelease(another())
			openOld := urdr.NewCommand(former.accounts, (*testv1.OpenRequest).GetAccountId, func(oldAccount, context.Context, *testv1.OpenRequest) ([]*testv1.FormerAccountEvent, error) {
				return oldDeposit(1), nil
			}, urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1"), urdr.WithoutAuthorization)
			former.start(t)
			now := &deployment{fixture: newFixtureFor(db, another)}
			openNow := urdr.NewCommand(urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(another()), "account"), (*testv1.OpenRequest).GetAccountId, func(Account, context.Context, *testv1.OpenRequest) ([]*testv1.AccountEvent, error) {
				return urdr.Events(testv1.AccountEvent_builder{Withdrawn: &testv1.Withdrawn{}}.Build()), nil
			}, urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1"), urdr.WithoutAuthorization)

			var servers []string
			var refused atomic.Int64
			serve := func(app *urdr.App, s *commandServer) {
				handler := app.Handler(urdrtestv1connect.ServeAccountService(s), urdr.ServeCommands(s.rpcs...))
				srv := httptest.NewUnstartedServer(handler)
				srv.EnableHTTP2 = protocol == "http2"
				srv.StartTLS()
				t.Cleanup(srv.Close)
				servers = append(servers, srv.Listener.Addr().String())
			}
			old := serveOpen(openOld, func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
				res, err := testv1.RespondAccountServiceOpen(openOld)(ctx, r)
				if err != nil {
					refused.Add(1)
				}
				return res, err
			})
			for range 9 {
				serve(former.app, old)
			}
			serve(now.app, serveOpen(openNow))
			at := "https://" + balance(t, servers)

			const clients, accounts = 8, 10
			for i := range accounts {
				storeWithdrawal(t, now, fmt.Sprint("a", i), 1)
			}
			var wg sync.WaitGroup
			for i := range clients {
				wg.Go(func() {
					transport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, ForceAttemptHTTP2: protocol == "http2"} //nolint:gosec // A server of this test.
					defer transport.CloseIdleConnections()
					conn := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: transport}, at))
					client := testv1.NewAccountServiceOpenClient(urdrv1connect.NewCommandServiceClient(conn))
					for n := range 3 * accounts {
						if _, err := client.Execute(ctx, openReq(fmt.Sprint("a", (i+n)%accounts), "")); err != nil {
							t.Errorf("client %d, command %d: %v", i, n, err)
						}
					}
				})
			}
			wg.Wait()
			if refused.Load() == 0 {
				t.Error("no command came to the former release")
			}
			t.Logf("the former release refused %d attempts of %d commands", refused.Load(), clients*3*accounts)
		})
	}
}

// When every process that knows the event has stopped, a client is told so at once, and
// keeps its connection. Others go on as before.
func TestAClientDoesNotLookForAReleaseThatDoesNotRun(t *testing.T) {
	ctx := awaitCtx(t)
	db, another := testStore(t)
	former := newFormerRelease(another())
	var refused atomic.Int64
	openOld := urdr.NewCommand(former.accounts, (*testv1.OpenRequest).GetAccountId, func(oldAccount, context.Context, *testv1.OpenRequest) ([]*testv1.FormerAccountEvent, error) {
		return oldDeposit(1), nil
	}, urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("account-id-v1"), urdr.WithoutAuthorization)
	former.start(t)
	now := &deployment{fixture: newFixtureFor(db, another)}
	running, stop := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		now.app.Run(running)
	}()
	storeWithdrawal(t, now, "a", 1)

	service := serveOpen(openOld, func(ctx context.Context, r *testv1.OpenRequest) (*testv1.OpenResponse, error) {
		res, err := testv1.RespondAccountServiceOpen(openOld)(ctx, r)
		if err != nil {
			refused.Add(1)
		}
		return res, err
	})
	srv := httptest.NewUnstartedServer(former.app.Handler(urdrtestv1connect.ServeAccountService(service), urdr.ServeCommands(service.rpcs...)))
	var connections atomic.Int64
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			connections.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	client := testv1.NewAccountServiceOpenClient(urdrv1connect.NewCommandServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL))))

	// searches checks that the client asks again and again while a process knows the event.
	searches := func() {
		t.Helper()
		const enough = 3
		refused.Store(0)
		asking, stop := context.WithCancel(ctx)
		defer stop()
		answer := make(chan error, 1)
		go func() {
			_, err := client.Execute(asking, openReq("a", ""))
			answer <- err
		}()
		for refused.Load() < enough {
			select {
			case err := <-answer:
				t.Fatalf("the client gave up after %d attempts: %v", refused.Load(), err)
			default:
				runtime.Gosched()
			}
		}
		stop()
		if err := <-answer; err == nil {
			t.Error("a release that does not know the event has decided the command")
		}
	}
	searches()

	stop()
	<-stopped
	refused.Store(0)
	connections.Store(0)
	const commands = 5
	for i := range commands {
		_, err := client.Execute(ctx, openReq("a", ""))
		if connect.CodeOf(err) != connect.CodeUnavailable || urdr.ReasonOf(err) != urdr.ReasonEventKnownNowhere {
			t.Errorf("the client is told %v", err)
		}
		if _, err := client.Execute(ctx, openReq(fmt.Sprint("b", i), "")); err != nil {
			t.Error(err)
		}
	}
	if n := refused.Load(); n != commands {
		t.Errorf("the client has asked %d times for %d commands", n, commands)
	}
	if n := connections.Load(); n > 1 {
		t.Errorf("the client has made %d connections", n)
	}

	// A process that only serves has had no command yet.
	serves := &deployment{fixture: newFixtureFor(db, another)}
	t.Cleanup(func() { _ = serves.app.Close() })
	serves.app.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/readyz", nil))
	for {
		out, err := serves.cell.ListProcesses(ctx, &v.ListProcessesRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if len(out.GetProcesses()) == 2 {
			break
		}
		runtime.Gosched()
	}
	searches()
}

// An Action of the former release cannot send a command on such a stream. The
// event goes to a process that can.
func TestASendGoesToTheReleaseThatKnowsTheEvent(t *testing.T) {
	t.Parallel()
	onDeployments(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		const events = 5
		var refused atomic.Int64
		var formers []*urdr.App
		for range 3 {
			former := newFormerRelease(open(nil).cell)
			opened := urdr.NewCommand(former.accounts, (*testv1.OpenRequest).GetAccountId, func(oldAccount, context.Context, *testv1.OpenRequest) ([]*testv1.FormerAccountEvent, error) {
				return urdr.Events(testv1.FormerAccountEvent_builder{Opened: &testv1.Opened{}}.Build()), nil
			})
			// Nothing may count as a failure: the first one would stop the group.
			bonus := urdr.NewAction(former.app, "bonus", urdr.WithMaxRetries(0))
			urdr.On(bonus, former.accounts, (*testv1.FormerAccountEvent).GetOpened, "send", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
				_, _, err := former.deposit.Send(ctx, a, "bonus", depositReq("to-"+a.ID, 1))
				if err != nil {
					refused.Add(1)
				}
				return err
			})
			former.start(t)
			if len(formers) == 0 {
				for i := range events {
					if _, err := opened.Execute(ctx, openReq(fmt.Sprint("a", i), "")); err != nil {
						t.Fatal(err)
					}
				}
			}
			formers = append(formers, former.app)
		}
		now := open(nil)
		bonus := urdr.NewAction(now.app, "bonus", urdr.WithMaxRetries(0))
		urdr.On(bonus, now.accounts, (*testv1.AccountEvent).GetOpened, "send", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			_, _, err := now.deposit.Send(ctx, a, "bonus", depositReq("to-"+a.ID, 1))
			return err
		})
		for i := range events {
			storeWithdrawal(t, now, fmt.Sprint("to-a", i), 1)
		}
		for _, app := range formers {
			urdrtest.Run(t, app)
		}
		for refused.Load() == 0 {
			if ctx.Err() != nil {
				t.Fatal("no event came to the former release")
			}
			runtime.Gosched()
		}
		urdrtest.Run(t, now.app)
		urdrtest.Settle(t, now.app)
		for i := range events {
			if state, version, err := now.accounts.State(ctx, fmt.Sprint("to-a", i)); err != nil || version != 3 || state.Balance != 1 {
				t.Errorf("account %d is %+v at %d, %v", i, state, version, err)
			}
		}
	})
}
