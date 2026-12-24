package urdr_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

func TestActionKeysSurviveLostAcknowledgement(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	notice := urdr.NewAction(f.app, "notifications")
	type keys [4]string
	effects := func(a urdr.ActionContext) keys {
		return keys{a.Effect("mail"), a.Effect("sms"), a.ItemEffect("mail", "a"), a.ItemEffect("mail", "b")}
	}
	sent := make(chan keys, 1)
	urdr.On(notice, f.accounts, (*testv1.AccountEvent).GetDeposited, "receipt",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			select {
			case sent <- effects(a):
			case <-ctx.Done():
				return ctx.Err()
			}
			<-ctx.Done()
			return ctx.Err()
		})
	f.migrate(t)
	result, err := f.deposit.Execute(ctx, depositReq("1", 7))
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, f.app)
	var want keys
	select {
	case want = <-sent:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if passed(t, f.cell, "notifications", result.Token) {
		t.Fatal("acknowledged an interrupted notification")
	}
	seen := map[string]bool{}
	for _, key := range want {
		if key == "" || seen[key] {
			t.Fatalf("expected distinct effect keys, got %v", want)
		}
		seen[key] = true
	}
	next := newFixtureFor(f.db, f.another)
	retry := urdr.NewAction(next.app, "notifications", urdr.WithWorkers(2))
	urdr.On(retry, next.accounts, (*testv1.AccountEvent).GetDeposited, "receipt",
		func(_ context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			select {
			case sent <- effects(a):
			default:
			}
			return nil
		})
	if err := next.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, next.app)
	if err := retry.Await(ctx, result.Token); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-sent:
		if got != want {
			t.Fatalf("redelivery keys %v, want %v", got, want)
		}
	default:
		t.Fatal("missing redelivery")
	}
}
