package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// A reactor is awaited like a background view: once Await returns, the
// reactor handled the command's events, so what its reaction did is there.
func TestAwaitingAReactorWaitsUntilItHandledTheCommandsEvents(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	bonus := urdr.NewReactor(f.app, "bonus")
	var failures atomic.Int32
	urdr.ReactTo(bonus, f.accounts, (*testv1.AccountEvent).GetOpened, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], _ *testv1.Opened) error {
		// A failing reaction is retried; Await goes on waiting for it.
		if failures.Add(1) == 1 {
			return errors.New("not yet")
		}
		_, _, err := f.deposit.Send(ctx, r, depositReq(r.ID, 100))
		return err
	})
	var _ urdr.Awaiter = bonus
	f.migrate(t)
	run(t, f.app)

	res, err := f.open.Execute(t.Context(), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bonus.Await(awaitCtx(t), res.Token); err != nil {
		t.Fatal(err)
	}
	if got := f.balance(t, "1"); got != 100 {
		t.Errorf("balance after awaiting the reactor = %d, want its bonus of 100", got)
	}
	if err := bonus.Await(t.Context(), ""); err != nil {
		t.Errorf("awaiting no token = %v, want nil", err)
	}
}

// While a reaction keeps failing, Await waits until its context ends.
func TestAwaitingAReactorEndsWithItsContext(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	stuck := urdr.NewReactor(f.app, "stuck")
	urdr.React(stuck, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return errors.New("mail server down")
	})
	f.migrate(t)
	run(t, f.app)

	res, err := f.deposit.Execute(t.Context(), depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if err := stuck.Await(ctx, res.Token); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("awaiting a failing reaction = %v, want the context's deadline", err)
	}
}
