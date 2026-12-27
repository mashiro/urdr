package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// TestAPreparedRequestIsForExecute sends one where urdr names the command.
func TestAPreparedRequestIsForExecute(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	sent := make(chan error, 1)
	reacting.OnEvery(urdr.NewAction(f.app, "sender"), f.accounts, "sender", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		saved, err := f.withdraw.Prepare(ctx, withdrawReq("other", 1))
		if err != nil {
			return err
		}
		_, _, sendErr := f.withdraw.Send(ctx, r.A, "withdraw", saved)
		sent <- sendErr
		return nil
	})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if err := <-sent; connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("Send: %v, want InvalidArgument", err)
	}
}

// TestADeliveredCommandKeepsItsTargets loses the response of a transfer that
// an Action sends. Then the destination has other target rules for a while.
func TestADeliveredCommandKeepsItsTargets(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source, destination := newFixture(t), newFixture(t)
	first := serveTransfer(transferTo(destination, "v1", (*testv1.TransferRequest).GetToId))
	destination.migrate(t)
	next := newFixtureFor(destination.db, destination.another)
	second := serveTransfer(transferTo(next, "v2", func(*testv1.TransferRequest) string { return "c" }))
	if _, err := destination.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}

	var stage atomic.Int32
	commands := &deployedCommands{CommandServiceClient: urdr.NewCommandService(first.rpcs...)}
	remote := testv1.NewAccountServiceTransferRemote(source.app, calling(func(ctx context.Context, r *testv1.TransferRequest) (*testv1.TransferResponse, error) {
		if stage.Load() == 1 {
			return second.transfer(ctx, r)
		}
		res, err := first.transfer(ctx, r)
		if err == nil && stage.CompareAndSwap(0, 1) {
			commands.deploy(urdr.NewCommandService(second.rpcs...))
			return nil, errNoResponse
		}
		return res, err
	}, commands))
	refused := make(chan error, 2)
	reacting.OnEvery(urdr.NewAction(source.app, "sender", urdr.WithMaxBackoff(20*time.Millisecond)), source.accounts, "sender", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		d, err := remote.Send(ctx, re.A, "move", transferReq("a", "b", 3))
		if d.GetOutcome() == urdrv1.Decision_OUTCOME_REJECTED {
			t.Errorf("rejected with %v", d)
		}
		if err != nil && urdr.ReasonOf(err) != "" {
			// The refusal is no proof that the first attempt was not decided, so
			// the second must not be prepared for the new rules.
			if refused <- err; len(refused) == 2 {
				commands.deploy(urdr.NewCommandService(first.rpcs...))
				stage.Store(2)
			}
		}
		return err
	})
	source.migrate(t)
	urdrtest.Run(t, source.app)
	if _, err := source.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	for range 2 {
		select {
		case err := <-refused:
			wantReason(t, err, urdr.ReasonTargetRulesChanged)
		default:
			t.Error("the new rules took the request")
		}
	}
	if n := commands.prepared.Load(); n != 1 {
		t.Errorf("the request was prepared %d times, want once", n)
	}
	for id, want := range map[string]int64{"a": 7, "b": 3, "c": 0} {
		if got := destination.balance(t, id); got != want {
			t.Errorf("balance of %s = %d, want %d", id, got, want)
		}
	}
}

// TestALookupIsNoSecondAttempt looks a request up while it is undecided and
// then executes it.
func TestALookupIsNoSecondAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	saved, err := f.deposit.Prepare(ctx, depositReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	before := proto.CloneOf(saved)
	if d, err := f.deposit.Lookup(ctx, saved); d != nil || err != nil {
		t.Fatalf("lookup = %v, %v", d, err)
	}
	if !proto.Equal(saved, before) || f.balance(t, "a") != 0 {
		t.Error("the lookup changed the request or ran the command")
	}
	if _, err := f.deposit.Execute(ctx, saved); err != nil || f.balance(t, "a") != 1 {
		t.Errorf("execute after a lookup: %v", err)
	}
}
