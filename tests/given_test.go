package urdr_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

func openedAs(email string) *testv1.AccountEvent {
	return testv1.Opened_builder{Email: email}.AccountEvent()
}

func depositOf(amount int64) *testv1.AccountEvent {
	return testv1.Deposited_builder{Amount: amount}.AccountEvent()
}

// Given events are those of a stream like any other: commands go on from them,
// also ones the stream has already, and groups handle them.
func TestGivenStartsFromEvents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	var mu sync.Mutex
	var handled []uint64
	reacting.OnEvery(urdr.NewAction(f.app, "seen"), f.accounts, "seen", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		handled = append(handled, r.Version)
		return nil
	})
	f.migrate(t)
	urdrtest.Given(t, f.app, "account", "1", openedAs("a@example.com"), depositOf(100))
	urdrtest.Given(t, f.app, "account", "1", depositOf(50))
	urdrtest.Given[*testv1.AccountEvent](t, f.app, "account", "1")

	res, err := f.withdraw.Execute(ctx, withdrawReq("1", 30))
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 4 || res.State.Balance != 120 || res.State.Email != "a@example.com" {
		t.Errorf("result = %+v, want version 4 with 120 left", res)
	}
	run(t, f.app)
	urdrtest.Settle(t, f.app)
	mu.Lock()
	defer mu.Unlock()
	if want := []uint64{1, 2, 3, 4}; !slices.Equal(handled, want) {
		t.Errorf("handled versions %v, want %v", handled, want)
	}
}

func TestGivenClaimsUniqueValues(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	emails := urdr.NewUnique(f.app, "email")
	urdr.ClaimUnique(emails, f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		if o := e.Event.GetOpened(); o != nil {
			tx.Claim(o.GetEmail())
		}
	})
	f.migrate(t)
	urdrtest.Given(t, f.app, "account", "1", openedAs("a@example.com"))
	_, err := f.open.Execute(t.Context(), openReq("2", "a@example.com"))
	wantCode(t, err, connect.CodeAlreadyExists)
}

// An older event is stored as given and upcast when read.
func TestGivenStoresAnOlderShape(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if d := e.GetDeposited(); d != nil {
			return testv1.MoneyIn_builder{Cents: d.GetAmount() * 100}.AccountEvent()
		}
		return e
	})
	f.migrate(t)
	urdrtest.Given(t, f.app, "account", "1", depositOf(5))
	state, _, err := f.accounts.State(t.Context(), "1")
	if err != nil {
		t.Fatal(err)
	}
	if state.MoneyIns != 1 || state.Balance != 5 {
		t.Errorf("state = %+v, want one MoneyIn of 5", state)
	}
}

// The events stay the caller's, so a test can give them again.
func TestGivenLeavesTheEventsAsTheyAre(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.accounts.Upcast("v1", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if d := e.GetDeposited(); d != nil {
			d.SetAmount(d.GetAmount() * 100)
		}
		return e
	})
	f.migrate(t)
	event := depositOf(5)
	urdrtest.Given(t, f.app, "account", "1", event)
	urdrtest.Given(t, f.app, "account", "2", event)
	if got := event.GetDeposited().GetAmount(); got != 5 {
		t.Errorf("the event given now has the amount %d, want 5", got)
	}
	for _, id := range []string{"1", "2"} {
		state, _, err := f.accounts.State(t.Context(), id)
		if err != nil || state.Balance != 500 {
			t.Errorf("state of %s = %+v, %v, want the balance 500", id, state, err)
		}
	}
}

func TestGivenStoresMoreEventsThanACommandCan(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	urdrtest.Given(t, f.app, "account", "1", slices.Repeat([]*testv1.AccountEvent{depositOf(1)}, 600)...)
	state, version, err := f.accounts.State(t.Context(), "1")
	if err != nil || version != 600 || state.Balance != 600 {
		t.Errorf("state = %+v at %d, %v, want 600 events", state, version, err)
	}
}

func TestGivenRefusesWhatCannotBeStored(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	for name, c := range map[string]struct {
		typ, id string
		event   proto.Message
	}{
		"an unknown stream type":  {"nothing", "1", depositOf(1)},
		"another stream's event":  {"account", "1", depositReq("1", 1)},
		"an event without a case": {"account", "1", &testv1.AccountEvent{}},
		"a stream without an id":  {"account", "", depositOf(1)},
	} {
		got := failures(t, func(tb testing.TB) { urdrtest.Given(tb, f.app, c.typ, c.id, c.event) })
		if len(got) != 1 {
			t.Errorf("%s: failures = %q, want one", name, got)
		} else {
			t.Logf("%s: %s", name, got[0])
		}
	}
	if n := countEvents(t, f.cell); n != 0 {
		t.Errorf("events = %d, want none", n)
	}
}
