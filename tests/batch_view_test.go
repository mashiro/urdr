package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

type accountDelivery = urdr.Delivery[*testv1.AccountEvent]

// broker keeps what a View sends to it, unless refuse says not to: then it takes
// none of the call's events.
type broker struct {
	mu sync.Mutex
	// calls are the events of each call, taken or not, and taken those of the
	// calls that succeeded.
	calls  [][]accountDelivery
	taken  []accountDelivery
	refuse func([]accountDelivery) error
}

// view registers a View that sends the events in batches.
func (b *broker) view(app *urdr.App, name string, accounts *urdr.Stream[Account, *testv1.AccountEvent], opts ...urdr.GroupOption) *urdr.View {
	view := urdr.NewView(app, name, opts...)
	urdr.ObserveBatch(view, accounts, b.send)
	return view
}

func (b *broker) send(_ context.Context, events []accountDelivery) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, slices.Clone(events))
	if b.refuse != nil {
		if err := b.refuse(events); err != nil {
			return err
		}
	}
	b.taken = append(b.taken, events...)
	return nil
}

// refusing makes the broker refuse the calls refuse returns an error for.
func (b *broker) refusing(refuse func([]accountDelivery) error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refuse = refuse
}

// events returns what the broker took, in order.
func (b *broker) events() []accountDelivery {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.taken)
}

// positions returns the events' positions.
func positions(events []accountDelivery) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.Position
	}
	return out
}

func TestABatchHasEachEventWithItsStream(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	b.view(f.app, "broker", f.accounts)
	f.migrate(t)
	urdrtest.Run(t, f.app)

	opened, err := f.open.Execute(urdr.WithActor(ctx, "alice"), openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	deposited, err := f.deposit.Execute(ctx, depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)

	got := b.events()
	if len(got) != 2 {
		t.Fatalf("got %d events, want two", len(got))
	}
	for i, want := range []string{endOf(t, opened.Token), endOf(t, deposited.Token)} {
		if e := got[i]; e.Position != want || e.Version != uint64(i+1) || e.Type != "account" || e.ID != "1" {
			t.Errorf("event %d is %s-%s version %d at %s, want account-1 version %d at %s", i, e.Type, e.ID, e.Version, e.Position, i+1, want)
		}
	}
	if got[0].Event.GetOpened().GetEmail() != "a@example.com" || got[1].Event.GetDeposited().GetAmount() != 5 {
		t.Errorf("events = %v, %v", got[0].Event, got[1].Event)
	}
	if m := got[0].Metadata; m.Actor != "alice" || m.Command != "urdrtest.v1.OpenRequest" {
		t.Errorf("the opening's metadata is %+v, want its command and actor", m)
	}
	st, err := ops.ReadStatus(ctx, f.app)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Groups) != 1 || st.Groups[0].Name != "broker" || st.Groups[0].TotalEvents != 2 {
		t.Errorf("the status lists the groups %+v, want the View at 2 total events", st.Groups)
	}
}

func TestAShardOrderedViewWaitsForEachEvent(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	b := &broker{}
	view := urdr.NewView(f.app, "ordered", urdr.WithMaxParked(0))
	urdr.Observe(view, f.accounts, func(ctx context.Context, e accountDelivery) error { return b.send(ctx, []accountDelivery{e}) })
	f.migrate(t)

	first := depositTo(t, f, "a", 1)
	second := depositTo(t, f, "b", 1)
	last := depositTo(t, f, "a", 1)
	want := []string{endOf(t, first), endOf(t, second), endOf(t, last)}
	b.refusing(func(events []accountDelivery) error {
		if slices.Contains(positions(events), want[1]) {
			return errors.New("second message refused")
		}
		return nil
	})
	urdrtest.Run(t, f.app)
	eventually(t, "only the accepted prefix advances", func() bool {
		return view.Err() != nil && passed(t, f.cell, "ordered", first)
	})
	if passed(t, f.cell, "ordered", second) || passed(t, f.cell, "ordered", last) {
		t.Fatal("the View acknowledged an unconfirmed message")
	}
	b.refusing(nil)
	urdrtest.Settle(t, f.app)
	if got := positions(b.events()); !slices.Equal(got, want) {
		t.Fatalf("accepted %v, want %v", got, want)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, call := range b.calls {
		// Only the refused message may repeat before the last send.
		expected := want[1]
		if i == 0 {
			expected = want[0]
		} else if i == len(b.calls)-1 {
			expected = want[2]
		}
		if len(call) != 1 || call[0].Position != expected {
			t.Errorf("call %d sent %v, want only %s", i, positions(call), expected)
		}
	}
}

func TestAViewSendsAgainWhatWasNotTaken(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newSingleShardFixture(t)
	b := &broker{}
	view := b.view(f.app, "broker", f.accounts)
	f.migrate(t)

	var want []string
	for i := range 5 {
		res, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i%2), 1))
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, endOf(t, res.Token))
	}
	// The broker is down for the first two calls.
	failures := 0
	b.refusing(func([]accountDelivery) error {
		if failures++; failures <= 2 {
			return errors.New("the broker is down")
		}
		return nil
	})
	urdrtest.Run(t, f.app)
	eventually(t, "the View reports the error it retries", func() bool { return view.Err() != nil })
	urdrtest.Settle(t, f.app)

	// The stream that failed comes later, in its own order.
	for i := range 2 {
		var stream []string
		for _, m := range b.events() {
			if m.ID == strconv.Itoa(i) {
				stream = append(stream, m.Position)
			}
		}
		var mine []string
		for j := i; j < len(want); j += 2 {
			mine = append(mine, want[j])
		}
		if !slices.Equal(stream, mine) {
			t.Errorf("the broker took %v of stream %d, want each event once, in order: %v", stream, i, mine)
		}
	}
	b.mu.Lock()
	calls := b.calls
	b.mu.Unlock()
	// The first call has the events read so far, from the first.
	if len(calls) < 3 {
		t.Fatalf("there were %d calls, want the two that failed and more", len(calls))
	}
	if first := positions(calls[0]); len(first) == 0 || len(first) > len(want) || !slices.Equal(first, want[:len(first)]) {
		t.Fatalf("the first call sent %v, want the events from the first on", first)
	}
	// After a failed batch the View sends its events one at a
	// time, so that the event it fails on is the one the broker does not
	// take.
	if got := positions(calls[1]); len(calls[0]) > 1 && !slices.Equal(got, want[:1]) {
		t.Errorf("the call after the failure sent %v, want the first event alone", got)
	}
	eventually(t, "the View clears its error", func() bool { return view.Err() == nil })
}

func TestAViewResumesWhereItStoppedInANewProcess(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	b.view(f.app, "broker", f.accounts)
	f.migrate(t)
	stop := run(t, f.app)
	first, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first process passes the deposit", func() bool { return passed(t, f.cell, "broker", first.Token) })
	stop()
	// Stored while no process runs the View.
	second, err := f.deposit.Execute(ctx, depositReq("1", 2))
	if err != nil {
		t.Fatal(err)
	}

	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	b.view(app, "broker", accounts)
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	want := []string{endOf(t, first.Token), endOf(t, second.Token)}
	if got := positions(b.events()); !slices.Equal(got, want) {
		t.Errorf("the broker took %v, want each deposit once: %v", got, want)
	}
}

func TestAPartitionedViewKeepsEachStreamsOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixtureOn(t, partitioned)
	b := &broker{}
	// One call in four fails, so that batches are sent again.
	calls := 0
	b.refuse = func([]accountDelivery) error {
		if calls++; calls%4 == 1 {
			return errors.New("the broker is down")
		}
		return nil
	}
	b.view(f.app, "broker", f.accounts, urdr.WithWorkers(4))
	f.migrate(t)
	urdrtest.Run(t, f.app)

	const accounts, deposits = 8, 10
	var wg sync.WaitGroup
	for a := range accounts {
		wg.Go(func() {
			for range deposits {
				if _, err := f.deposit.Execute(ctx, depositReq(fmt.Sprintf("%d", a), 1)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	urdrtest.Settle(t, f.app)

	versions := map[string]uint64{}
	// A partial send can repeat earlier events from the same grant.
	seen := map[string]accountDelivery{}
	for _, e := range b.events() {
		if prior, ok := seen[e.Position]; ok {
			if !proto.Equal(prior.Event, e.Event) || prior.ID != e.ID || prior.Version != e.Version {
				t.Fatalf("redelivery changed %v into %v", prior, e)
			}
			continue
		}
		seen[e.Position] = e
		if e.Version != versions[e.ID]+1 {
			t.Fatalf("account %s's version %d came after its version %d", e.ID, e.Version, versions[e.ID])
		}
		versions[e.ID]++
	}
	for a := range accounts {
		if got := versions[fmt.Sprintf("%d", a)]; got != deposits {
			t.Errorf("account %d has %d events, want %d", a, got, deposits)
		}
	}
}

func TestABatchFailsOnTheEventThatIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	b.view(f.app, "broker", f.accounts)
	f.migrate(t)

	// The refused event is deep in the batch, after events the broker
	// takes.
	var tokens []string
	for _, amount := range []int64{1, 2, 3, 4, 13, 5} {
		res, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, endOf(t, res.Token))
	}
	refused := 4
	unlucky := tokens[refused]
	b.refusing(func(events []accountDelivery) error {
		if slices.Contains(positions(events), unlucky) {
			return errors.New("too large")
		}
		return nil
	})
	urdrtest.Run(t, f.app)

	// The view comes to fail on the refused event itself, not on the
	// first of the batch it was in.
	eventually(t, "the View fails on the refused event", func() bool {
		st, err := ops.ReadStatus(ctx, f.app)
		return err == nil && st.Groups[0].Failing == unlucky && st.Groups[0].TotalEvents == uint64(len(tokens))
	})
	if got := positions(b.events()); !slices.Equal(got, tokens[:refused]) {
		t.Errorf("the broker took %v, want the events before the refused one: %v", got, tokens[:refused])
	}
	b.refusing(nil)
	urdrtest.Settle(t, f.app)
	// The acknowledged prefix is not sent again.
	if got := positions(b.events()); !slices.Equal(got, tokens) {
		t.Errorf("the broker took %v, want each event once: %v", got, tokens)
	}
}

func TestRunWithoutAViewSendsNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	view := b.view(f.app, "broker", f.accounts)
	counter := urdr.NewAction(f.app, "counter")
	reacting.OnEvery(counter, f.accounts, "counter", func(context.Context, reacting.Event[*testv1.AccountEvent]) error { return nil })
	f.migrate(t)
	urdrtest.Run(t, f.app, urdr.Except(view))

	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the deposit", func() bool { return passed(t, f.cell, "counter", res.Token) })
	if got := b.events(); len(got) != 0 {
		t.Errorf("the broker took %v, want nothing from a process that does not run the View", positions(got))
	}
}

func TestAnUnavailableBrokerDoesNotSplitOrExhaustTheBatch(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	b := &broker{}
	view := b.view(f.app, "outage", f.accounts, urdr.WithMaxRetries(0), urdr.WithDestination(urdr.NewDestination(1, 10000)))
	f.migrate(t)
	var last string
	for i := range 4 {
		d, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		last = d.Token
	}
	b.refusing(func(ms []accountDelivery) error {
		if len(ms) != 4 {
			t.Errorf("outage split a batch of four into %d", len(ms))
			return nil
		}
		switch len(b.calls) {
		case 1:
			return connect.NewError(connect.CodeUnavailable, "connection down")
		case 2:
			return connect.NewError(connect.CodeResourceExhausted, "destination overloaded")
		}
		return nil
	})
	urdrtest.Run(t, f.app)
	if err := view.Await(ctx, last); err != nil {
		t.Fatal(err, view.Err())
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.calls) != 3 || len(b.taken) != 4 {
		t.Fatalf("%d attempts, %d accepted", len(b.calls), len(b.taken))
	}
	for _, attempt := range b.calls {
		if !slices.Equal(positions(attempt), positions(b.taken)) {
			t.Errorf("changed order or identity")
		}
	}
}
