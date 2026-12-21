package urdr_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// depositsInCents rewrites the old Deposited into MoneyIn.
func depositsInCents(e *testv1.AccountEvent) *testv1.AccountEvent {
	if e.WhichEvent() != testv1.AccountEvent_Deposited_case {
		return e
	}
	return testv1.AccountEvent_builder{
		MoneyIn: testv1.MoneyIn_builder{Cents: e.GetDeposited().GetAmount() * 100}.Build(),
	}.Build()
}

func TestUpcastRewritesOldEventsWhereverTheyAreRead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.accounts.Upcast(depositsInCents)
	var mu sync.Mutex
	var projected []bool // whether each projected event was a MoneyIn
	urdr.Observe(urdr.NewReactor(f.app, "cases"), f.accounts, func(_ context.Context, e urdr.Delivery[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		projected = append(projected, e.Event.WhichEvent() == testv1.AccountEvent_MoneyIn_case)
		return nil
	})
	f.migrate(t)
	client := eventClient(t, f)

	// The handler still decides the old event.
	res, err := f.deposit.Execute(ctx, depositReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.MoneyIns != 1 || res.State.Balance != 3 {
		t.Errorf("state after the command = %+v, want the deposit applied as MoneyIn", res.State)
	}
	again, err := f.deposit.Execute(ctx, depositReq("1", 4))
	if err != nil {
		t.Fatal(err)
	}
	if again.State.MoneyIns != 2 || again.State.Balance != 7 {
		t.Errorf("state rebuilt from events = %+v, want both deposits as MoneyIn", again.State)
	}
	run(t, f.app)
	urdrtest.Settle(t, f.app)
	mu.Lock()
	if len(projected) != 2 || !projected[0] || !projected[1] {
		t.Errorf("projected %v, want two MoneyIn", projected)
	}
	mu.Unlock()

	// What is stored stays as it was written.
	raw, err := f.cell.ReadLatest(ctx, urdrv1.ReadLatestRequest_builder{Limit: 2}.Build())
	if err != nil || len(raw.GetRecords()) != 2 {
		t.Fatal(raw, err)
	}
	stored := raw.GetRecords()[0].GetEvent().GetEventCase()
	if stored != "deposited" {
		t.Errorf("stored %q, want deposited", stored)
	}

	subCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	stream, err := client.Subscribe(subCtx, &urdrv1.SubscribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var event testv1.AccountEvent
	if err := receive(t, stream, 1)[0].GetEvent().UnmarshalTo(&event); err != nil {
		t.Fatal(err)
	}
	if event.GetMoneyIn().GetCents() != 300 {
		t.Errorf("subscribed event = %v, want MoneyIn of 300 cents", &event)
	}
}

func TestCachedUpcast(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	for id, every := range map[string]uint64{"a": 0, "b": 10} {
		reader := f.anotherProcess()
		reader.accounts.SnapshotEvery(every, "v1")
		reader.accounts.Upcast(func(e *testv1.AccountEvent) *testv1.AccountEvent {
			if d := e.GetDeposited(); d != nil {
				d.SetAmount(d.GetAmount() * 100)
			}
			return e
		})
		// The first event is loaded from storage and the second comes from Append.
		deposit(t, f, id, 1)
		if got := deposit(t, reader, id, 2); got.State.Balance != 300 {
			t.Fatalf("command balance = %d, want 300", got.State.Balance)
		}
		for _, version := range []uint64{1, 2, 2} {
			state, at, err := reader.accounts.StateAt(t.Context(), id, version)
			want := []int64{0, 100, 300}[version]
			if err != nil || at != version || state.Balance != want {
				t.Errorf("snapshot interval %d, version %d: got %+v at %d, %v, want balance %d", every, version, state, at, err, want)
			}
		}
	}
}
