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

// TestAScheduledCommandOutlastsAConflict schedules a command that claims a
// value of another stream. The conflict has the code of a rejection, but the
// command was not decided and runs once the value is free.
func TestAScheduledCommandOutlastsAConflict(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	urdr.ClaimUnique(urdr.NewUnique(f.app, "email"), f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		if e.Event.HasOpened() {
			tx.Claim(e.Event.GetOpened().GetEmail())
		} else {
			tx.ReleaseAll()
		}
	})
	var decided atomic.Int32
	claim := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(a Account, ctx context.Context, r *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			decided.Add(1)
			return a.OpenAccount(ctx, openReq(r.GetAccountId(), "taken@example.com"))
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId), urdr.WithTargetRules[*testv1.NoopRequest]("test"))
	f.migrate(t)
	if _, err := f.open.Execute(ctx, openReq("owner", "taken@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, f.app)
	if _, err := scheduleNew(ctx, claim, "later", time.Now(), testv1.NoopRequest_builder{AccountId: "waiting"}.Build()); err != nil {
		t.Fatal(err)
	}
	// The second run proves that the first conflict did not end the timer.
	eventually(t, "the command is tried again", func() bool { return decided.Load() > 1 })
	if _, err := f.deposit.Execute(ctx, depositReq("owner", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the command runs", func() bool {
		_, version, err := f.accounts.State(ctx, "waiting")
		return err == nil && version == 1
	})
	urdrtest.Settle(t, f.app)
	if got := scheduled(t, f); got != 0 {
		t.Errorf("%d timers are left", got)
	}
}

// TestAScheduledCommandKeepsItsTargets deploys other target rules between the
// time a command is scheduled and the time it is due.
func TestAScheduledCommandKeepsItsTargets(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixtureFor(testCellStore(t, 1, 0))
	toB := transferTo(f, "v1", (*testv1.TransferRequest).GetToId)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(ctx, toB, "later", time.Now(), transferReq("a", "b", 3)); err != nil {
		t.Fatal(err)
	}
	next := newFixtureFor(f.db, f.another)
	transferTo(next, "v2", func(*testv1.TransferRequest) string { return "c" })
	nextCtx, stop := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() { defer close(ended); next.app.Run(nextCtx) }()
	fireNext(t, next, "after")
	stop()
	<-ended
	for _, sc := range schedules(t, f.cell) {
		if sc.Timer.ID == "later" && (sc.Firing || sc.Attempts != 0) {
			t.Errorf("%+v: the new rules took the command", sc)
		}
	}
	if got := f.balance(t, "c"); got != 0 {
		t.Errorf("the new rules moved %d to c", got)
	}
	// The old rules still run it.
	urdrtest.Run(t, f.app)
	eventually(t, "the old rules run the command", func() bool { return f.balance(t, "b") == 3 })
}

// TestAPreparedRequestIsForExecute sends one where urdr names the command.
func TestAPreparedRequestIsForExecute(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	sent := make(chan [3]error, 1)
	reacting.OnEvery(urdr.NewAction(f.app, "sender"), f.accounts, "sender", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		saved, err := f.withdraw.Prepare(ctx, withdrawReq("other", 1))
		if err != nil {
			return err
		}
		_, _, sendErr := f.withdraw.Send(ctx, r.A, "withdraw", saved)
		_, scheduleErr := scheduleNew(ctx, f.withdraw, "timer", time.Now(), saved)
		sent <- [3]error{sendErr, f.withdraw.Schedule(ctx, r.A, "timer", r.RecordedAt, saved), scheduleErr}
		return nil
	})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	if _, err := f.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	for i, err := range <-sent {
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", [3]string{"Send", "Schedule", "ScheduleAt"}[i], err)
		}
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
	remote := testv1.NewAccountServiceTransferRemote(calling(func(ctx context.Context, r *testv1.TransferRequest) (*testv1.TransferResponse, error) {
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
