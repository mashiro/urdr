package celltest

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
)

func directTimer(id string) *v.TimerName {
	return cellstate.NameMessage(store.TimerName{Kind: store.TimerDirect, Command: "add", ID: id})
}

func scheduledRequest(request string, due time.Time) *v.ScheduledRequest {
	return v.ScheduledRequest_builder{
		Request: []byte(request), Targets: []*v.StreamName{v.StreamName_builder{Type: "cart", Id: "scheduled"}.Build()},
		InputDigest: []byte(request), Due: timestamppb.New(due),
	}.Build()
}

// timerCaller makes the calls about direct reservations.
type timerCaller struct{ urdr.Cell }

func (c timerCaller) schedule(ctx context.Context, name, id string, generation uint64, due time.Time) (*v.TimerBooking, error) {
	res, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: directTimer(name), Reserve: v.TimerReservation_builder{
		Epoch: c.Epoch(), ReservationId: id, Generation: generation, Schedule: scheduledRequest("a", due),
	}.Build()}.Build())
	return res.GetBooking(), err
}

// cancel cancels a reservation of an epoch.
func (c timerCaller) cancel(ctx context.Context, name, epoch, id string) (*v.TimerBooking, error) {
	res, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: directTimer(name), Cancel: v.TimerReservation_builder{
		Epoch: epoch, ReservationId: id, Schedule: scheduledRequest("a", time.Now()),
	}.Build()}.Build())
	return res.GetBooking(), err
}

// timerWorker can run every command.
func timerWorker(poller string, run func(store.Scheduled) bool) cellstate.TimerWorker {
	return cellstate.TimerWorker{Poller: poller, Runs: func(string) bool { return true }, Check: func(store.Scheduled) error { return nil }, Run: func(sc store.Scheduled) cellstate.Ran {
		if run(sc) {
			return cellstate.RanDone
		}
		return cellstate.RanFailed
	}}
}

// fire runs every command that is due now and returns their operations.
func (c timerCaller) fire(t *testing.T, done bool) []string {
	t.Helper()
	var fired []string
	for j := range c.Shards() {
		err := cellstate.FireDue(t.Context(), c, j, timerWorker("", func(sc store.Scheduled) bool { fired = append(fired, sc.Key); return done }), new(cellstate.DueSweep), func(int) {})
		if err != nil {
			t.Fatal(err)
		}
	}
	return fired
}

// checkTimers changes timers under the grants of an Action.
func checkTimers(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	const name = "orders"
	p := newParker(t, c, "events", 2)
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "placed"}.Build(),
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "paid", TimerOwner: "placed"}.Build(),
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: "other"}.Build(),
	}}.Build()
	sub, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	a, b := p.streams[0], p.streams[1]
	pull := func() string {
		t.Helper()
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId()}.Build())
		if err != nil || d.GetGrant().GetGrantId() == "" {
			t.Fatalf("pull %v: %v", d, err)
		}
		return d.GetGrant().GetGrantId()
	}
	// More timers than shards, so that some are not on the shard of the event.
	timer := func(i int) *v.TimerName {
		return cellstate.NameMessage(store.TimerName{Kind: store.TimerOfAction, Owner: "placed", Command: "add", ID: fmt.Sprint("unpaid/", i)})
	}
	due := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	change := func(grant string, i int, handler, position string, s *v.ScheduledRequest) *v.ChangeTimerRequest {
		return v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: timer(i), Reaction: v.TimerReaction_builder{
			Subscriber: name, GrantId: grant, Position: position, ProcessingId: handler, Schedule: s,
		}.Build()}.Build()
	}
	accept := func(what string, r *v.ChangeTimerRequest) *v.ChangeTimerResponse {
		t.Helper()
		out, err := c.ChangeTimer(ctx, r)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return out
	}
	refuse := func(what string, r *v.ChangeTimerRequest, want connect.Code) {
		t.Helper()
		_, err := c.ChangeTimer(ctx, r)
		wantCode(t, what, err, want)
	}
	waiting := func() map[string]store.Scheduled {
		t.Helper()
		all, err := cellstate.Schedules(ctx, c, store.ScheduleFilter{Owner: store.TimerOwner{Kind: store.TimerOfAction, Name: "placed"}})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]store.Scheduled{}
		for _, sc := range all {
			out[sc.Timer.ID] = sc
		}
		return out
	}

	p.add(a, 3)
	grant := pull()
	at := p.at[a]
	const timers = 6
	for i := range timers {
		accept("schedule", change(grant, i, "placed", at[0], scheduledRequest("a", due)))
	}
	if got := waiting(); len(got) != timers || !got["unpaid/1"].Due.Equal(due) || got["unpaid/1"].Key != cellstate.TimerOperation(timer(1), at[0]) {
		t.Fatal(got)
	}
	again := accept("the same event again", change(grant, 0, "placed", at[0], scheduledRequest("a", due.Add(time.Minute))))
	if !again.GetDue().AsTime().Equal(due) {
		t.Fatal("the due time changed", again)
	}
	refuse("another request of the same event", change(grant, 0, "placed", at[0], scheduledRequest("b", due)), connect.CodeFailedPrecondition)
	refuse("a cancellation of the same event", change(grant, 0, "placed", at[0], nil), connect.CodeFailedPrecondition)
	// A timer that fired keeps its last event and not the request.
	accept("a timer that is due", change(grant, timers, "placed", at[0], scheduledRequest("now", time.Now().Add(-time.Minute))))
	if got := (timerCaller{c}).fire(t, true); len(got) != 1 || got[0] != cellstate.TimerOperation(timer(timers), at[0]) {
		t.Fatal(got)
	}
	accept("the same event after the firing", change(grant, timers, "placed", at[0], scheduledRequest("now", time.Now().Add(-time.Minute))))
	var fired cellstate.Timer
	if _, err := cellstate.Get(ctx, c, cellstate.TimerShard(c.Shards(), timer(timers)), cellstate.TimerKey(timer(timers)), &fired); err != nil || fired.Position != at[0] || fired.Schedule != nil {
		t.Fatal(fired, err)
	}
	refuse("a handler that does not own the timer", change(grant, 0, "other", at[1], nil), connect.CodeFailedPrecondition)
	refuse("a handler that is not in the group", change(grant, 0, "unknown", at[1], nil), connect.CodeFailedPrecondition)
	former := change(grant, 0, "placed", at[1], nil)
	former.SetSourceEpoch("former")
	refuse("work from before a restore", former, connect.CodeFailedPrecondition)
	accept("a cancellation by a handler that shares the timer", change(grant, 0, "paid", at[1], nil))
	accept("an older event after the cancellation", change(grant, 0, "placed", at[0], scheduledRequest("a", due)))
	if got := waiting(); len(got) != timers-1 {
		t.Fatal("the older event brought the timer back", got)
	}

	if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: grant}.Build()); err != nil {
		t.Fatal(err)
	}
	refuse("a grant that was acknowledged", change(grant, 0, "placed", at[2], scheduledRequest("a", due)), connect.CodeAborted)

	p.add(b, 1)
	p.add(a, 1)
	grant = pull()
	refuse("an event of another stream", change(grant, 0, "placed", p.at[b][0], scheduledRequest("a", due)), connect.CodeFailedPrecondition)
	refuse("an event outside of the grant", change(grant, 1, "placed", at[2], nil), connect.CodeInvalidArgument)
	if _, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: name, Paused: true}.Build()); err != nil {
		t.Fatal(err)
	}
	accept("a worker that finishes after a pause", change(grant, 0, "placed", p.at[a][3], scheduledRequest("c", due)))
	if got := waiting(); len(got) != timers || string(got["unpaid/0"].Data) != "c" {
		t.Fatal(got)
	}
	for _, key := range []string{cellstate.TimerKey(timer(1)), cellstate.DueQueue(c.Epoch()) + "1/x"} {
		_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: []*v.StateChange{cellstate.Delete(key, cellstate.Any)}}.Build())
		wantCode(t, "a write around the call", err, connect.CodeFailedPrecondition)
	}
}

// checkTimerRaces lets two processes change one timer at the same time. In each
// round exactly one of them wins, and the record says which.
func checkTimerRaces(t *testing.T, cell urdr.Cell) {
	ctx := t.Context()
	c := timerCaller{cell}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	both := func(a, b func() error) (error, error) {
		var first error
		var wg sync.WaitGroup
		wg.Go(func() { first = a() })
		second := b()
		wg.Wait()
		return first, second
	}
	if _, err := c.schedule(ctx, "later", "a", 0, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	later := cellstate.ReservationOperation(source(t, c), c.Epoch(), directTimer("later"), "a")
	_, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: directTimer("later"), Claim: v.TimerFiring_builder{OperationId: later}.Build()}.Build())
	wantCode(t, "a claim by a worker whose clock is ahead", err, connect.CodeAborted)
	var generation uint64
	for i := range 12 {
		id := func(who string) string { return fmt.Sprint(who, i) }
		due := time.Now().Add(-time.Second)
		schedule := func(who string) func() error {
			return func() error { _, err := c.schedule(ctx, "race", id(who), generation, due); return err }
		}
		a, b := both(schedule("a"), schedule("b"))
		won, lost := id("a"), b
		if a != nil {
			won, lost = id("b"), a
		}
		if (a == nil) == (b == nil) || connect.CodeOf(lost) != connect.CodeAborted {
			t.Fatalf("round %d: two reservations of one generation: %v and %v", i, a, b)
		}
		// The reply was lost, so the winner asks again.
		if out, err := c.schedule(ctx, "race", won, generation, due); err != nil || out.GetState() != v.TimerBooking_STATE_SCHEDULED || out.GetGeneration() != generation+1 {
			t.Fatal(out, err)
		}
		operation := cellstate.ReservationOperation(source(t, c), c.Epoch(), directTimer("race"), won)
		claim := v.ChangeTimerRequest_builder{Timer: directTimer("race"), Claim: v.TimerFiring_builder{OperationId: operation}.Build()}.Build()
		var booking *v.TimerBooking
		var firing *v.ChangeTimerResponse
		canceled, claimed := both(
			func() (err error) { booking, err = c.cancel(ctx, "race", c.Epoch(), won); return err },
			func() (err error) { firing, err = c.ChangeTimer(ctx, proto.CloneOf(claim)); return err },
		)
		if canceled != nil {
			t.Fatalf("round %d: %v", i, canceled)
		}
		want := v.TimerBooking_STATE_CANCELED
		if claimed == nil {
			want = v.TimerBooking_STATE_FIRING
		} else {
			wantCode(t, "a claim after the cancellation", claimed, connect.CodeAborted)
		}
		if booking.GetState() != want || booking.GetCurrentGeneration() != generation+2 {
			t.Fatalf("round %d: the cancellation says %v and the claim %v", i, booking, claimed)
		}
		generation += 2
		if claimed == nil {
			_, err := c.ChangeTimer(ctx, claim)
			wantCode(t, "a second claim", err, connect.CodeAborted)
			_, err = c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: directTimer("race"), Claim: v.TimerFiring_builder{OperationId: operation, Version: firing.GetFiringVersion()}.Build()}.Build())
			wantCode(t, "a claim during the lease of another worker", err, connect.CodeAborted)
			settle := v.ChangeTimerRequest_builder{Timer: directTimer("race"), Settle: v.TimerFiring_builder{OperationId: operation, Version: firing.GetFiringVersion()}.Build()}.Build()
			if _, err := c.ChangeTimer(ctx, settle); err != nil {
				t.Fatal(err)
			}
		}
		if got := c.fire(t, true); len(got) != 0 {
			t.Fatalf("round %d: %q ran again", i, got)
		}
	}
	// Two workers that find the same command run it once.
	for i := range 8 {
		name := fmt.Sprint("due", i)
		if _, err := c.schedule(ctx, name, "a", 0, time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	runs := map[string]int{}
	work := func() (err error) {
		for j := range c.Shards() {
			if err = cellstate.FireDue(ctx, c, j, timerWorker("", func(sc store.Scheduled) bool {
				mu.Lock()
				defer mu.Unlock()
				runs[sc.Key]++
				return true
			}), new(cellstate.DueSweep), func(int) {}); err != nil {
				return err
			}
		}
		return nil
	}
	if a, b := both(work, work); a != nil || b != nil || len(runs) != 8 {
		t.Fatal(a, b, runs)
	}
	for key, n := range runs {
		if n != 1 {
			t.Errorf("%s ran %d times", key, n)
		}
	}
}

func source(t *testing.T, c urdr.Cell) string {
	t.Helper()
	id, err := c.Identity(t.Context(), &v.IdentityRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return id.GetSource()
}

// checkTimerGrants changes timers with a grant that does not cover them: for an
// event outside of it, and in the name of another subscriber.
func checkTimerGrants(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	p := newParker(t, c, "events", 2)
	a, b := p.streams[0], p.streams[1]
	contracts, grants := map[string]string{}, map[string]string{}
	for _, name := range []string{"orders", "mails"} {
		group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: name}.Build(),
		}}.Build()
		sub, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
		if err != nil {
			t.Fatal(err)
		}
		contracts[name] = sub.GetContractId()
	}
	p.add(a, 1)
	for name, contract := range contracts {
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: contract}.Build())
		if err != nil || len(d.GetGrant().GetRecords()) != 1 {
			t.Fatal(d, err)
		}
		grants[name] = d.GetGrant().GetGrantId()
	}
	p.add(b, 1)
	change := func(name, grant, position string) error {
		_, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{
			SourceEpoch: c.Epoch(),
			Timer:       cellstate.NameMessage(store.TimerName{Kind: store.TimerOfAction, Owner: name, Command: "add", ID: "late"}),
			Reaction: v.TimerReaction_builder{
				Subscriber: name, GrantId: grant, Position: position, ProcessingId: name, Schedule: scheduledRequest("a", time.Now().Add(time.Hour)),
			}.Build(),
		}.Build())
		return err
	}
	wantCode(t, "a timer for an event outside the grant", change("orders", grants["orders"], p.at[b][0]), connect.CodeInvalidArgument)
	wantCode(t, "a timer with the grant of another subscriber", change("orders", grants["mails"], p.at[a][0]), connect.CodeAborted)
	if err := change("orders", grants["orders"], p.at[a][0]); err != nil {
		t.Error("a timer under the grant of its event:", err)
	}
}

// checkTimerSkips skips a failed event while its handlers still change timers.
// A worker that lost its grant to the skip can neither schedule nor cancel, and
// the skip leaves a timer of an earlier event alone.
func checkTimerSkips(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	const name, rounds = "orders", 8
	p := newParker(t, c, "events", rounds)
	handler := func(id, owner string) *v.GroupHandler {
		return v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added"}, ProcessingId: id, TimerOwner: owner, OptionalProcessing: true}.Build()
	}
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{handler("reserve", ""), handler("cancel", "reserve")}}.Build()
	sub, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name, Contract: group, FromNow: new(true)}.Build())
	if err != nil {
		t.Fatal(err)
	}
	pull := func() *v.PullDeliveryResponse {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: name, ContractId: sub.GetContractId(), MaxParked: 16}.Build())
			if err != nil {
				t.Fatal(err)
			}
			if d.GetGrant().GetGrantId() != "" {
				return d
			}
		}
		t.Fatal("no grant")
		return nil
	}
	ack := func(d *v.PullDeliveryResponse, park ...*v.ParkedEvent) {
		t.Helper()
		if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), Park: park, MaxBackoffMillis: 1}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	timer := func(id string) *v.TimerName {
		return cellstate.NameMessage(store.TimerName{Kind: store.TimerOfAction, Owner: "reserve", Command: "add", ID: id})
	}
	due := scheduledRequest("a", time.Now().Add(-time.Minute))
	change := func(d *v.PullDeliveryResponse, id, processing, position string, s *v.ScheduledRequest) error {
		_, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: c.Epoch(), Timer: timer(id), Reaction: v.TimerReaction_builder{
			Subscriber: name, GrantId: d.GetGrant().GetGrantId(), Position: position, ProcessingId: processing, Schedule: s,
		}.Build()}.Build())
		return err
	}
	var want []string
	for i := range rounds {
		stream := p.streams[i]
		earlier, late := fmt.Sprint("earlier/", i), fmt.Sprint("late/", i)
		p.add(stream, 1)
		d := pull()
		if err := change(d, earlier, "reserve", p.at[stream][0], due); err != nil {
			t.Fatal(err)
		}
		ack(d)
		p.add(stream, 1)
		at := p.at[stream]
		ack(pull(), p.fails(stream, 2))
		held := pull()
		skip := func() error {
			_, err := c.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: name, Position: at[1], Actor: "operator"}.Build())
			return err
		}
		schedule := func() error { return change(held, late, "reserve", at[1], due) }
		cancel := func() error { return change(held, earlier, "cancel", at[1], nil) }
		var scheduled, canceled, skipped error
		if i == 0 {
			// The worker is certain to be late.
			skipped, scheduled, canceled = skip(), schedule(), cancel()
			wantCode(t, "a schedule after the skip", scheduled, connect.CodeAborted)
			wantCode(t, "a cancellation after the skip", canceled, connect.CodeAborted)
		} else {
			var wg sync.WaitGroup
			wg.Go(func() { scheduled = schedule() })
			wg.Go(func() { canceled = cancel() })
			skipped = skip()
			wg.Wait()
		}
		if skipped != nil {
			t.Fatalf("round %d: skip: %v", i, skipped)
		}
		if scheduled == nil {
			want = append(want, cellstate.TimerOperation(timer(late), at[1]))
		} else {
			wantCode(t, "a schedule that lost to the skip", scheduled, connect.CodeAborted)
		}
		if canceled != nil {
			wantCode(t, "a cancellation that lost to the skip", canceled, connect.CodeAborted)
			want = append(want, cellstate.TimerOperation(timer(earlier), at[0]))
		}
		wantCode(t, "a repeated schedule with the revoked grant", schedule(), connect.CodeAborted)
		wantCode(t, "a repeated cancellation with the revoked grant", cancel(), connect.CodeAborted)
		held = pull()
		if got := held.GetSkipped(); len(got) != 1 || got[0] != 0 {
			t.Fatalf("round %d: skipped %v", i, got)
		}
		wantCode(t, "a schedule for the skipped event", schedule(), connect.CodeFailedPrecondition)
		wantCode(t, "a cancellation for the skipped event", cancel(), connect.CodeFailedPrecondition)
		ack(held)
	}
	got := (timerCaller{c}).fire(t, true)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("fired %q, want %q", got, want)
	}
}
