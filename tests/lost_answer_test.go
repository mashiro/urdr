package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// lostAnswerCell loses the answer of the first commit, and then one read.
type lostAnswerCell struct {
	urdr.Cell
	lost, interrupted atomic.Bool
}

func (c *lostAnswerCell) CommitDecision(ctx context.Context, r *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	out, err := c.Cell.CommitDecision(ctx, r)
	if err == nil && c.lost.CompareAndSwap(false, true) {
		return nil, connect.NewError(connect.CodeUnavailable, "lost answer")
	}
	return out, err
}

func (c *lostAnswerCell) ReadHistory(ctx context.Context, r *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	if c.lost.Load() && c.interrupted.CompareAndSwap(false, true) {
		return nil, connect.NewError(connect.CodeUnavailable, "lost read")
	}
	return c.Cell.ReadHistory(ctx, r)
}

// tailReads counts the reads of a stream's history.
type tailReads struct {
	urdr.Cell
	reads atomic.Int32
	down  atomic.Bool
}

func (c *tailReads) ReadHistory(ctx context.Context, r *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	c.reads.Add(1)
	if c.down.Load() {
		return nil, connect.NewError(connect.CodeUnavailable, "down")
	}
	return c.Cell.ReadHistory(ctx, r)
}

func TestACommandOutlivesALostAnswer(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cell := &lostAnswerCell{Cell: open()}
	app := urdr.New(cell)
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit, urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
	req := withID(depositReq("11", 7), "one")
	old, err := cmd.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !cell.lost.Load() || !cell.interrupted.Load() || old.Version != 1 || old.State.Balance != 7 {
		t.Fatal("lost response was not recovered")
	}
	next, err := cmd.Execute(ctx, withID(depositReq("11", 5), "two"))
	if err != nil || next.Version != 2 {
		t.Fatal(next, err)
	}
	again, err := cmd.Execute(ctx, req)
	if err != nil || again.Token != old.Token || again.Version != 1 || again.State.Balance != 7 {
		t.Fatal(again, err)
	}
	if _, err = cmd.Execute(ctx, withID(depositReq("11", 8), "one")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	r := urdr.NewView(app, "audit")
	seen := make(chan string, 4)
	urdr.Observe(r, accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error { seen <- d.Position; return nil })
	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); app.Run(run) }()
	defer func() { stop(); <-done }()
	for _, token := range []string{old.Token, next.Token} {
		if err = r.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != 2 {
		t.Fatal(len(seen))
	}
}

func TestStateReadsOnlyTheTail(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	ctx := t.Context()
	service := &tailReads{Cell: open()}
	seed, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	events := make([]*v1.DecidedEvent, 257)
	for i := range events {
		events[i] = v1.DecidedEvent_builder{EventCase: "deposited", Data: seed}.Build()
	}
	commit := func(expected uint64, id string, batch []*v1.DecidedEvent) {
		_, err := service.CommitDecision(ctx, v1.CommitDecisionRequest_builder{StreamType: "account", StreamId: "11", Command: "seed", CommandId: id, ExpectedVersion: expected, Events: batch}.Build())
		if err != nil {
			t.Fatal(err)
		}
	}
	commit(0, "initial", events[:256])
	commit(256, "tail", events[256:])
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](urdr.New(service), "account")
	accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		d := e.GetDeposited()
		d.SetAmount(d.GetAmount() + 1)
		return e
	})
	check := func(at, want uint64) {
		got, v, err := accounts.StateAt(ctx, "11", at)
		if err != nil || v != want || got.Balance != 2*int64(want) {
			t.Fatal(got, v, err)
		}
	}
	check(0, 257)
	service.reads.Store(0)
	commit(257, "peer", events[:1])
	check(0, 258)
	check(0, 258)
	if n := service.reads.Load(); n != 2 {
		t.Errorf("want one read of the tail each, got %d", n)
	}
	check(1, 1)
	service.down.Store(true)
	if _, _, err := accounts.StateAt(ctx, "11", 0); err == nil {
		t.Fatal("served cached state without the Cell")
	}
}

func TestMetadataReachesAnotherApp(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cell := open()
	app := urdr.New(cell)
	if err := app.Check(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	cmd := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))

	cmdCtx := urdr.WithActor(urdr.WithCorrelationID(ctx, "corr-42"), "alice")
	out, err := cmd.Execute(cmdCtx, withID(depositReq("meta-1", 10), "cmd-meta-1"))
	if err != nil {
		t.Fatal(err)
	}

	assertDelivery := func(subName string) string {
		t.Helper()
		client := urdr.New(cell)
		stream := urdr.NewStream[Account, *testv1.AccountEvent](client, "account")
		r := urdr.NewView(client, subName)
		gotCh := make(chan urdr.Delivery[*testv1.AccountEvent], 1)
		urdr.Observe(r, stream, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
			select {
			case gotCh <- d:
			default:
			}
			return nil
		})
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); client.Run(runCtx) }()
		defer func() { stop(); <-done }()
		if err := r.Await(ctx, out.Token); err != nil {
			t.Fatal(err)
		}
		d := <-gotCh
		if d.Metadata.Actor != "alice" {
			t.Errorf("%s: actor = %q, want alice", subName, d.Metadata.Actor)
		}
		if d.Metadata.CorrelationID != "corr-42" {
			t.Errorf("%s: correlation_id = %q, want corr-42", subName, d.Metadata.CorrelationID)
		}
		if d.Metadata.RunID == "" {
			t.Errorf("%s: run_id is empty, want non-empty", subName)
		}
		if d.Metadata.Command == "" {
			t.Errorf("%s: command is empty, want non-empty", subName)
		}
		return d.IdempotencyKey("charge")
	}

	if assertDelivery("live-meta") == "" {
		t.Fatal("empty effect key")
	}
}
