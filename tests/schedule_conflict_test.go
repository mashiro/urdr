package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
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
