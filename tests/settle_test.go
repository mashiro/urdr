package urdr_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// staleStore answers one read of a follower's progress, once armed, as
// caught up: a status read while a scheduled command runs can miss it and
// its events alike.
type staleStore struct {
	urdr.Cell
	armed atomic.Bool
}

func (s *staleStore) SubscriberProgress(ctx context.Context, names []string) ([]urdr.Progress, error) {
	p, err := s.Cell.SubscriberProgress(ctx, names)
	if err == nil && s.armed.CompareAndSwap(true, false) {
		for i := range p {
			p[i].Behind, p[i].Lag = 0, 0
		}
	}
	return p, err
}

func TestSettleDoesNotTrustOneStatus(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	st := &staleStore{Cell: another()}
	app := urdr.New(st)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	open := testv1.NewAccountServiceOpenCommand(accounts, Account.OpenAccount)
	var reacted atomic.Int32
	reacting.OnEvery(urdr.NewAction(app, "slow"), accounts, "slow", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		time.Sleep(200 * time.Millisecond)
		reacted.Add(1)
		return nil
	})
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	if _, err := open.Execute(t.Context(), openReq("1", "owner@example.com")); err != nil {
		t.Fatal(err)
	}
	st.armed.Store(true)
	urdrtest.Settle(t, app)
	if n := reacted.Load(); n != 1 {
		t.Errorf("reacted %d times when Settle returned, want 1", n)
	}
}

type runKey struct{}

func TestRunContextGivesTheWorkTheContextsValues(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var got atomic.Value
	reacting.OnEvery(urdr.NewAction(f.app, "values"), f.accounts, "values", func(ctx context.Context, _ reacting.Event[*testv1.AccountEvent]) error {
		got.Store(ctx.Value(runKey{}))
		return nil
	})
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.WithValue(t.Context(), runKey{}, "framework"))
	urdrtest.RunContext(ctx, t, f.app)
	// Its end does not stop the work.
	cancel()
	if _, err := f.open.Execute(t.Context(), openReq("1", "owner@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	if v := got.Load(); v != "framework" {
		t.Errorf("the reaction's context has %v, want the value RunContext was given", v)
	}
}
