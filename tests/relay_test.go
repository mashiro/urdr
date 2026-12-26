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
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/publish"
	"github.com/mashiro/urdr/urdrtest"
)

// broker is a Publisher that keeps what it is given, as a broker would,
// unless refuse says not to: then it takes none of the call's messages.
type broker struct {
	mu sync.Mutex
	// calls are the messages of each call, taken or not, and taken those
	// of the calls that succeeded.
	calls  [][]publish.Message
	taken  []publish.Message
	refuse func([]publish.Message) error
}

func (b *broker) Publish(_ context.Context, messages []publish.Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, slices.Clone(messages))
	if b.refuse != nil {
		if err := b.refuse(messages); err != nil {
			return err
		}
	}
	b.taken = append(b.taken, messages...)
	return nil
}

// refusing makes the broker refuse the calls refuse returns an error for.
func (b *broker) refusing(refuse func([]publish.Message) error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refuse = refuse
}

// messages returns what the broker took, in order.
func (b *broker) messages() []publish.Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.taken)
}

// published decodes what the broker took.
func (b *broker) published(t *testing.T) []*urdrv1.Event {
	t.Helper()
	var events []*urdrv1.Event
	for _, m := range b.messages() {
		events = append(events, eventOf(t, m))
	}
	return events
}

// eventOf decodes a message's event, checking that the message names it.
func eventOf(t *testing.T, m publish.Message) *urdrv1.Event {
	t.Helper()
	e := &urdrv1.Event{}
	if err := proto.Unmarshal(m.Value, e); err != nil {
		t.Fatal(err)
	}
	if want := e.GetPosition(); m.ID != want {
		t.Errorf("the message's ID is %q, want its event's key %s", m.ID, want)
	}
	if want := e.GetStreamType() + "-" + e.GetStreamId(); m.Key != want {
		t.Errorf("the message's key is %q, want its event's stream %s", m.Key, want)
	}
	return e
}

// ids returns the messages' IDs.
func ids(messages []publish.Message) []string {
	out := make([]string, len(messages))
	for i, m := range messages {
		out[i] = m.ID
	}
	return out
}

func TestARelayPublishesEachEventWithItsStreamAsTheKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "broker", b)
	urdr.Publish(relay, f.accounts)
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

	got := b.messages()
	if len(got) != 2 {
		t.Fatalf("published %d messages, want the two events", len(got))
	}
	for i, want := range []struct {
		key   string
		event string
	}{{endOf(t, opened.Token), "opened"}, {endOf(t, deposited.Token), "deposited"}} {
		e := eventOf(t, got[i])
		if e.GetPosition() != want.key || e.GetVersion() != uint64(i+1) || e.GetStreamType() != "account" || e.GetStreamId() != "1" {
			t.Errorf("message %d is %s-%s version %d at %s, want account-1 version %d at %s",
				i, e.GetStreamType(), e.GetStreamId(), e.GetVersion(), e.GetPosition(), i+1, want.key)
		}
		union := &testv1.AccountEvent{}
		if err := e.GetEvent().UnmarshalTo(union); err != nil {
			t.Fatal(err)
		}
		headers := []publish.Header{{Key: publish.HeaderStreamType, Value: "account"}, {Key: publish.HeaderEvent, Value: want.event}}
		if !slices.Equal(got[i].Headers, headers) {
			t.Errorf("message %d has the headers %v, want %v", i, got[i].Headers, headers)
		}
	}
	first := eventOf(t, got[0])
	if first.GetMetadata().GetActor() != "alice" || first.GetMetadata().GetCommand() != "urdrtest.v1.OpenRequest" {
		t.Errorf("the opening's metadata is %v, want its command and actor", first.GetMetadata())
	}

	// A relay is listed among the groups.
	st, err := ops.ReadStatus(ctx, f.app)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Groups) != 1 || st.Groups[0].Name != "broker" || st.Groups[0].TotalEvents != 2 {
		t.Errorf("the status lists the groups %+v, want the relay at 2 total events", st.Groups)
	}
}

func TestARelayPublishesAnExposedStreamTypesTranslation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	urdr.Publish(urdr.NewRelay(f.app, "broker", b), urdr.Expose(f.accounts, publicAccount))
	f.migrate(t)
	urdrtest.Run(t, f.app)

	if _, err := f.open.Execute(urdr.WithActor(ctx, "alice"), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	// Left out by the translation.
	if _, err := f.withdraw.Execute(ctx, withdrawReq("1", 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)

	got := b.messages()
	if len(got) != 2 {
		t.Fatalf("published %d messages, want the two events translated", len(got))
	}
	for i, want := range []struct {
		version uint64
		event   string
		cents   int64
	}{{1, "opened", 0}, {3, "balance_changed", 500}} {
		e := eventOf(t, got[i])
		public := &testv1.PublicAccountEvent{}
		if err := e.GetEvent().UnmarshalTo(public); err != nil {
			t.Fatal(err)
		}
		if e.GetVersion() != want.version || public.GetBalanceChanged().GetCents() != want.cents {
			t.Errorf("message %d is version %d, %v; want version %d with %d cents", i, e.GetVersion(), public, want.version, want.cents)
		}
		if got[i].Headers[1].Value != want.event {
			t.Errorf("message %d names the event %q, want %s", i, got[i].Headers[1].Value, want.event)
		}
		if m := e.GetMetadata(); m.GetCommand() != "" || m.GetActor() != "" {
			t.Errorf("message %d has the metadata %v, want neither the command nor the actor", i, m)
		}
	}
}

func TestShardOrderedRelayWaitsForEachAcceptance(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "ordered", b, urdr.WithMaxParked(0))
	urdr.Publish(relay, f.accounts)
	f.migrate(t)

	first := depositTo(t, f, "a", 1)
	second := depositTo(t, f, "b", 1)
	last := depositTo(t, f, "a", 1)
	want := []string{endOf(t, first), endOf(t, second), endOf(t, last)}
	b.refusing(func(messages []publish.Message) error {
		if slices.Contains(ids(messages), want[1]) {
			return errors.New("second message refused")
		}
		return nil
	})
	urdrtest.Run(t, f.app)
	eventually(t, "only the accepted prefix advances", func() bool {
		return relay.Err() != nil && passed(t, f.cell, "ordered", first)
	})
	if passed(t, f.cell, "ordered", second) || passed(t, f.cell, "ordered", last) {
		t.Fatal("the relay acknowledged an unconfirmed message")
	}
	b.refusing(nil)
	urdrtest.Settle(t, f.app)
	if got := ids(b.messages()); !slices.Equal(got, want) {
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
		if len(call) != 1 || call[0].ID != expected {
			t.Errorf("call %d sent %v, want only %s", i, ids(call), expected)
		}
	}
}

func TestARelayPublishesAgainWhatItsPublisherDidNotTake(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newSingleShardFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "broker", b)
	urdr.Publish(relay, f.accounts)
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
	b.refusing(func([]publish.Message) error {
		if failures++; failures <= 2 {
			return errors.New("the broker is down")
		}
		return nil
	})
	urdrtest.Run(t, f.app)
	eventually(t, "the relay reports the error it retries", func() bool { return relay.Err() != nil })
	urdrtest.Settle(t, f.app)

	// The stream that failed comes later, in its own order.
	for i := range 2 {
		var stream []string
		for _, m := range b.messages() {
			if m.Key == "account-"+strconv.Itoa(i) {
				stream = append(stream, m.ID)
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
	if first := ids(calls[0]); len(first) == 0 || len(first) > len(want) || !slices.Equal(first, want[:len(first)]) {
		t.Fatalf("the first call published %v, want the events from the first on", first)
	}
	// After a failed batch the relay publishes its messages one at a
	// time, so that the event it fails on is the one the broker does not
	// take.
	if got := ids(calls[1]); len(calls[0]) > 1 && !slices.Equal(got, want[:1]) {
		t.Errorf("the call after the failure published %v, want the first event alone", got)
	}
	eventually(t, "the relay clears its error", func() bool { return relay.Err() == nil })
}

func TestARelayResumesWhereItStoppedInANewProcess(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	urdr.Publish(urdr.NewRelay(f.app, "broker", b), f.accounts)
	f.migrate(t)
	stop := run(t, f.app)
	first, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first process passes the deposit", func() bool { return passed(t, f.cell, "broker", first.Token) })
	stop()
	// Stored while no process runs the relay.
	second, err := f.deposit.Execute(ctx, depositReq("1", 2))
	if err != nil {
		t.Fatal(err)
	}

	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.Publish(urdr.NewRelay(app, "broker", b), accounts)
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	want := []string{endOf(t, first.Token), endOf(t, second.Token)}
	if got := ids(b.messages()); !slices.Equal(got, want) {
		t.Errorf("the broker took %v, want each deposit once: %v", got, want)
	}
}

func TestAPartitionedRelayKeepsEachStreamsOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixtureOn(t, partitioned)
	b := &broker{}
	// One call in four fails, so that batches are published again.
	calls := 0
	b.refuse = func([]publish.Message) error {
		if calls++; calls%4 == 1 {
			return errors.New("the broker is down")
		}
		return nil
	}
	urdr.Publish(urdr.NewRelay(f.app, "broker", b, urdr.WithWorkers(4)), f.accounts)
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
	// A partial publish can replay earlier messages from the same grant.
	seen := map[string]*urdrv1.Event{}
	for _, e := range b.published(t) {
		if prior, ok := seen[e.GetPosition()]; ok {
			if !proto.Equal(prior, e) {
				t.Fatalf("redelivery changed %v into %v", prior, e)
			}
			continue
		}
		seen[e.GetPosition()] = e
		if e.GetVersion() != versions[e.GetStreamId()]+1 {
			t.Fatalf("account %s's version %d was published after its version %d", e.GetStreamId(), e.GetVersion(), versions[e.GetStreamId()])
		}
		versions[e.GetStreamId()]++
	}
	for a := range accounts {
		if got := versions[fmt.Sprintf("%d", a)]; got != deposits {
			t.Errorf("account %d has %d events published, want %d", a, got, deposits)
		}
	}
}

func TestARelaySkipsTheEventItsPublisherRefuses(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "broker", b)
	urdr.Publish(relay, f.accounts)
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
	b.refusing(func(messages []publish.Message) error {
		if slices.Contains(ids(messages), unlucky) {
			return errors.New("too large")
		}
		return nil
	})
	urdrtest.Run(t, f.app)

	// The relay comes to fail on the refused event itself, not on the
	// first of the batch it was in.
	eventually(t, "the relay fails on the refused event", func() bool {
		st, err := ops.ReadStatus(ctx, f.app)
		return err == nil && st.Groups[0].Failing == unlucky && st.Groups[0].TotalEvents == uint64(len(tokens))
	})
	if err := ops.SkipFailed(ctx, relay, ""); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	var want []string
	for k, tok := range tokens {
		if k != refused {
			want = append(want, tok)
		}
	}
	got := ids(b.messages())
	// The acknowledged prefix stays published once across the skip.
	if !slices.Equal(got, want) {
		t.Errorf("the broker took %v, want the events around the skipped one: %v", got, want)
	}
	if rs := skips(t, f.cell, ""); len(rs) != 1 || rs[0].Position != unlucky || rs[0].Error == "" {
		t.Fatalf("skipped = %+v, want the refused event with its error", rs)
	}
}

func TestRunWithoutARelayPublishesNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "broker", b)
	urdr.Publish(relay, f.accounts)
	counter := urdr.NewAction(f.app, "counter")
	reacting.OnEvery(counter, f.accounts, "counter", func(context.Context, reacting.Event[*testv1.AccountEvent]) error { return nil })
	f.migrate(t)
	urdrtest.Run(t, f.app, urdr.Except(relay))

	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the deposit", func() bool { return passed(t, f.cell, "counter", res.Token) })
	if got := b.messages(); len(got) != 0 {
		t.Errorf("the broker took %v, want nothing from a process that does not run the relay", ids(got))
	}
}

func TestRegisteringARelayWrongPanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	relay := urdr.NewRelay(f.app, "broker", &broker{})
	urdr.Publish(relay, f.accounts)
	for name, register := range map[string]func(){
		"a nil Publisher":      func() { urdr.NewRelay(f.app, "other", nil) },
		"a stream type twice":  func() { urdr.Publish(relay, urdr.Expose(f.accounts, publicAccount)) },
		"a group's name":       func() { urdr.NewAction(f.app, "broker") },
		"a partition's marker": func() { urdr.NewRelay(f.app, "a#b", &broker{}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("registering a relay with %s did not panic", name)
				}
			}()
			register()
		}()
	}
}

func TestAnUnavailableBrokerDoesNotSplitOrExhaustTheBatch(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "outage", b, urdr.WithMaxRetries(0))
	urdr.Publish(relay, f.accounts)
	f.migrate(t)
	var last string
	for i := range 4 {
		d, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i), 1))
		if err != nil {
			t.Fatal(err)
		}
		last = d.Token
	}
	b.refusing(func(ms []publish.Message) error {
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
	if err := relay.Await(ctx, last); err != nil {
		t.Fatal(err, relay.Err())
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.calls) != 3 || len(b.taken) != 4 {
		t.Fatalf("%d attempts, %d accepted", len(b.calls), len(b.taken))
	}
	for _, attempt := range b.calls {
		if !slices.Equal(ids(attempt), ids(b.taken)) {
			t.Errorf("changed order or identity")
		}
	}
}

func TestRelaySplitsARejectedBatchAcrossRateWindows(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	b := &broker{}
	relay := urdr.NewRelay(f.app, "split", b, urdr.WithDestination(urdr.NewDestination(1, 1)))
	urdr.Publish(relay, f.accounts)
	f.migrate(t)
	var last string
	for i := range 2 {
		d, err := f.deposit.Execute(ctx, depositReq("account", int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		last = d.Token
	}
	b.refusing(func(ms []publish.Message) error {
		if len(b.calls) == 1 {
			if len(ms) != 2 {
				t.Errorf("got %d messages in the first batch", len(ms))
			}
			return errors.New("rejected batch")
		}
		if len(ms) != 1 {
			t.Errorf("retried a rejected batch with %d messages", len(ms))
		}
		return nil
	})
	urdrtest.Run(t, f.app)
	if err := relay.Await(ctx, last); err != nil {
		t.Fatal(err, relay.Err())
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.calls) != 3 || !slices.Equal(ids(b.taken), ids(b.calls[0])) {
		t.Fatalf("got %d calls and %d messages", len(b.calls), len(b.taken))
	}
}
