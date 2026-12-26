package urdr_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// TestAReleaseThatChangesASendRepeatsNone stops a release after its send and
// before the event is done. The next release handles the event again and makes
// another request for the same send, as it may after any change of the handler.
// The send was decided, so it counts and the event goes on.
func TestAReleaseThatChangesASendRepeatsNone(t *testing.T) {
	t.Parallel()
	for name, next := range map[string]func(id string) *testv1.DepositRequest{
		"nothing":        func(id string) *testv1.DepositRequest { return depositReq(id, 1) },
		"another amount": func(id string) *testv1.DepositRequest { return depositReq(id, 20) },
		"another stream": func(string) *testv1.DepositRequest { return depositReq("2", 1) },
		"both":           func(string) *testv1.DepositRequest { return depositReq("2", 20) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			register := func(f *fixture, request func(id string) *testv1.DepositRequest, sent func(context.Context, error) error) *urdr.Action {
				bonus := urdr.NewAction(f.app, "bonus")
				urdr.On(bonus, f.accounts, (*testv1.AccountEvent).GetOpened, "bonus",
					func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
						return sent(ctx, f.deposit.SendAccepted(ctx, a, "welcome", request(a.ID)))
					})
				return bonus
			}
			former := newFixture(t)
			former.migrate(t)
			delivered := make(chan struct{})
			register(former, func(id string) *testv1.DepositRequest { return depositReq(id, 1) }, func(ctx context.Context, err error) error {
				if err != nil {
					t.Error(err)
				}
				close(delivered)
				<-ctx.Done()
				return ctx.Err()
			})
			res, err := former.open.Execute(ctx, openReq("1", "a@example.com"))
			if err != nil {
				t.Fatal(err)
			}
			runCtx, stop := context.WithCancel(ctx)
			ended := make(chan struct{})
			go func() { defer close(ended); former.app.Run(runCtx) }()
			<-delivered
			stop()
			<-ended

			after := newFixtureFor(former.db, former.another)
			bonus := register(after, next, func(_ context.Context, err error) error {
				if err != nil {
					t.Errorf("the send of the next release: %v", err)
				}
				return nil
			})
			urdrtest.Run(t, after.app)
			if err := bonus.Await(ctx, res.Token); err != nil {
				t.Fatal(err)
			}
			if first, second := after.balance(t, "1"), after.balance(t, "2"); first != 1 || second != 0 {
				t.Errorf("balances %d and %d, want the deposit of the former release alone", first, second)
			}
		})
	}
}
