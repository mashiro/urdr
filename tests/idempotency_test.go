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
	"github.com/mashiro/urdr/subscriber"
	"github.com/mashiro/urdr/urdrtest"
)

// A reaction's idempotency key for an effect is the same on every retry,
// differs between events and effects, and is the one a subscriber gets for
// the event.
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

	stream, err := eventClient(t, f).Subscribe(ctx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	events := receive(t, stream, 3)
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
		if got := subscriber.IdempotencyKey(e, "receipt"); got != k[0] {
			t.Errorf("event %s: subscriber key %s, want the reaction's %s", e.GetPosition(), got, k[0])
		}
		if subscriber.IdempotencyKey(e, "sms") == k[0] {
			t.Errorf("event %s: another effect has the same key", e.GetPosition())
		}
		if seen[k[0]] {
			t.Errorf("event %s: key %s is another event's too", e.GetPosition(), k[0])
		}
		seen[k[0]] = true
	}
}
