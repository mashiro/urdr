package urdr_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// A reaction's idempotency key for an effect is the same on every retry and
// differs between events and effects.
func TestAnIdempotencyKeyIsTheEventsAndTheEffects(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var mu sync.Mutex
	keys := map[string][]string{}
	tries := map[string]int{}
	reacting.OnEvery(urdr.NewAction(f.app, "mailer"), f.accounts, "mailer", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		k := r.Position
		keys[k] = append(keys[k], r.IdempotencyKey("receipt"))
		if tries[k]++; tries[k] == 1 {
			return errors.New("the mail server is down")
		}
		return nil
	})
	transfer := newTransfer(f)
	f.migrate(t)
	urdrtest.Run(t, f.app)

	// A run with one event, and a run with two, on two streams.
	if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := transfer.Execute(ctx, transferReq("a", "b", 3)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)

	events := received(t, watch(t, adminClient(t, f), urdrv1.WatchEventsRequest_builder{Latest: 3}.Build()), 3)
	mu.Lock()
	defer mu.Unlock()
	seen := map[string]bool{}
	for _, e := range events {
		k := keys[e.GetPosition()]
		// A later failure can replay the same grant from its beginning.
		if len(k) < 2 || len(slices.Compact(slices.Clone(k))) != 1 {
			t.Errorf("event %s: keys %v, want the same on every try", e.GetPosition(), k)
			continue
		}
		if seen[k[0]] {
			t.Errorf("event %s: key %s is another event's too", e.GetPosition(), k[0])
		}
		seen[k[0]] = true
	}
}
