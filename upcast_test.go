package urdr_test

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
	urdr.On(urdr.NewInline(f.app, "cases"), f.accounts, func(_ context.Context, _ *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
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
	mu.Lock()
	if len(projected) != 2 || !projected[0] || !projected[1] {
		t.Errorf("projected %v, want two MoneyIn", projected)
	}
	mu.Unlock()

	// What is stored stays as it was written.
	var stored string
	if err := f.db.QueryRow(`SELECT event FROM urdr_events WHERE version = 1`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != "deposited" {
		t.Errorf("stored %q, want deposited", stored)
	}

	subCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	stream, err := client.Subscribe(subCtx, connect.NewRequest(&urdrv1.SubscribeRequest{}))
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
