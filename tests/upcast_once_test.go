package urdr_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// centsInPlace destroys its input, so converting an event twice shows.
func centsInPlace(e *testv1.AccountEvent) *testv1.AccountEvent {
	if d := e.GetDeposited(); d != nil {
		d.SetAmount(d.GetAmount() * 100)
	}
	return e
}

// The state, every claim, the delivery and a replay each convert the stored 5
// once, although the conversion changes the event it gets.
func TestEveryPathUpcastsOnce(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.accounts.Upcast("v1", centsInPlace)
	var claims []*urdr.Unique
	for i := range 3 {
		u := urdr.NewUnique(f.app, fmt.Sprintf("amount_%d", i))
		urdr.ClaimUnique(u, f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
			if d := e.Event.GetDeposited(); d != nil {
				tx.Claim(fmt.Sprint(d.GetAmount()))
			}
		})
		claims = append(claims, u)
	}
	var mu sync.Mutex
	var delivered []int64
	urdr.Observe(urdr.NewReactor(f.app, "amounts"), f.accounts, func(_ context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		delivered = append(delivered, e.Event.GetDeposited().GetAmount())
		return nil
	})
	f.migrate(t)

	res, err := f.deposit.Execute(ctx, depositReq("a", 5))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 500 {
		t.Errorf("state = %d, want 500", res.State.Balance)
	}
	for i, u := range claims {
		if owner, ok, err := u.Lookup(ctx, "500"); err != nil || !ok || owner != "a" {
			t.Errorf("claim %d on 500 = %q, %v, %v, want a", i, owner, ok, err)
		}
	}
	run(t, f.app)
	urdrtest.Settle(t, f.app)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(delivered, []int64{500}) {
		t.Errorf("delivered %v, want 500", delivered)
	}
	var replayed []int64
	if err := f.accounts.Replay(ctx, func(_ context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
		replayed = append(replayed, e.Event.GetDeposited().GetAmount())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(replayed, []int64{500}) {
		t.Errorf("replayed %v, want 500", replayed)
	}
}
