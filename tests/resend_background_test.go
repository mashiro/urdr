package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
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
