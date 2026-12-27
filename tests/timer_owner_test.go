package urdr_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// The timer of an Action belongs to the processing ID, so another handler of the
// Action can cancel it, and a handler with the same ID for the same command but
// timers of its own cannot.
func TestAnActionsTimersBelongToAProcessingID(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	action := urdr.NewAction(f.app, "orders")
	for _, owner := range []string{"unpaid", "gift"} {
		urdr.On(action, f.accounts, (*testv1.AccountEvent).GetOpened, owner, func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			return f.deposit.Schedule(ctx, a, "expire/"+a.ID, a.RecordedAt.Add(time.Hour), depositReq(a.ID, 1))
		})
	}
	urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "paid", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		return f.deposit.Cancel(ctx, a, "expire/"+a.ID)
	}, urdr.WithTimersOf("unpaid"))
	f.migrate(t)
	urdrtest.Run(t, f.app)

	if _, err := f.open.Execute(ctx, openReq("a", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	owners := func() (out []string) {
		for name := range timers(t, f.cell) {
			owner, _, _ := strings.Cut(name, "/")
			out = append(out, owner)
		}
		slices.Sort(out)
		return out
	}
	if got := owners(); !slices.Equal(got, []string{"gift", "unpaid"}) {
		t.Fatalf("timers of %q", got)
	}
	list, err := operatorClient(t, f.app).ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{ProcessingId: "unpaid"}.Build())
	if err != nil || len(list.GetCommands()) != 1 || list.GetCommands()[0].GetProcessingId() != "unpaid" || list.GetCommands()[0].GetTimerId() != "expire/a" {
		t.Errorf("the timers of unpaid = %v, %v", list, err)
	}
	history, err := f.accounts.History(ctx, "a", 0, 0)
	if err != nil || len(history.Events) != 1 {
		t.Fatal(history.Events, err)
	}
	if due := timers(t, f.cell)["unpaid/urdrtest.v1.DepositRequest/expire/a"].Due; !due.Equal(history.Events[0].RecordedAt.Add(time.Hour).Truncate(time.Microsecond)) {
		t.Errorf("due %v, want an hour after the event of %v", due, history.Events[0].RecordedAt)
	}
	depositsToA(t, f, 5)
	urdrtest.Settle(t, f.app)
	if got := owners(); !slices.Equal(got, []string{"gift"}) {
		t.Errorf("timers of %q after the cancellation, want the one of gift", got)
	}
	if err := action.Err(); err != nil {
		t.Error(err)
	}
}

func TestWithTimersOfNamesAnEarlierHandler(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	action := urdr.NewAction(f.app, "orders")
	on := func(id string, opts ...urdr.ActionOption) (refusal any) {
		defer func() { refusal = recover() }()
		urdr.On(action, f.accounts, (*testv1.AccountEvent).GetOpened, id, func(context.Context, urdr.ActionContext, *testv1.Opened) error { return nil }, opts...)
		return nil
	}
	if on("unknown", urdr.WithTimersOf("later")) == nil {
		t.Error("the owner is not registered")
	}
	if got := on("owner"); got != nil {
		t.Fatal(got)
	}
	if got := on("shares", urdr.WithTimersOf("owner")); got != nil {
		t.Fatal(got)
	}
	if on("chain", urdr.WithTimersOf("shares")) == nil {
		t.Error("the owner has no timers of its own")
	}
}

// The first stream that changes a timer keeps it.
func TestATimerBelongsToOneStream(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	r := urdr.NewAction(f.app, "shared", urdr.WithMaxBackoff(20*time.Millisecond))
	urdr.On(r, f.accounts, (*testv1.AccountEvent).GetDeposited, "shared", func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
		return f.deposit.Schedule(ctx, re, "one", re.RecordedAt.Add(time.Hour), depositReq(re.ID, d.GetAmount()))
	})
	f.migrate(t)
	run(t, f.app)
	res := depositsToA(t, f, 1)
	if err := r.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("b", 2)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the event of another stream fails", func() bool { return r.Err() != nil })
	if err := r.Err(); !strings.Contains(err.Error(), "stream") {
		t.Errorf("Err() = %v, want it to name the other stream", err)
	}
	if got := timers(t, f.cell)["shared/urdrtest.v1.DepositRequest/one"]; amount(t, got) != 1 {
		t.Errorf("timer = %+v, want the one of the first stream", got)
	}
}

// loseTimers loses the answers to changes of timers, as a connection that breaks
// after the Cell committed.
type loseTimers struct {
	urdr.Cell
	left atomic.Int32
}

func (c *loseTimers) ChangeTimer(ctx context.Context, r *urdrv1.ChangeTimerRequest) (*urdrv1.ChangeTimerResponse, error) {
	out, err := c.Cell.ChangeTimer(ctx, r)
	if err == nil && c.left.Add(-1) >= 0 {
		return nil, connect.NewError(connect.CodeUnavailable, "the answer got lost")
	}
	return out, err
}

func losingTimers(t *testing.T) (*fixture, *loseTimers) {
	t.Helper()
	db, another := testStore(t)
	cell := &loseTimers{Cell: another()}
	return newFixtureFor(db, func() urdr.Cell { return cell }), cell
}

// The Cell commits a timer apart from the acknowledgement. The event is
// delivered again when the answer got lost, and the first change stays.
func TestAnEventChangesATimerOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// again is what the handler sends when the event comes again.
		again int64
		fails bool
	}{{"same command", 5, false}, {"another command", 6, true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, cell := losingTimers(t)
			cell.left.Store(1)
			var calls atomic.Int32
			first := time.Now().Add(time.Hour).Truncate(time.Microsecond)
			r := urdr.NewAction(f.app, "later", urdr.WithMaxBackoff(20*time.Millisecond))
			urdr.On(r, f.accounts, (*testv1.AccountEvent).GetDeposited, "later/deposited", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Deposited) error {
				n := calls.Add(1)
				amount := int64(5)
				if n > 1 {
					amount = tc.again
				}
				return f.deposit.Schedule(ctx, re, "one", first.Add(time.Duration(n-1)*time.Minute), depositReq("target", amount))
			})
			f.migrate(t)
			run(t, f.app)
			res := depositsToA(t, f, 1)
			if tc.fails {
				eventually(t, "the change is refused", func() bool { return connect.CodeOf(r.Err()) == connect.CodeFailedPrecondition })
			} else if err := r.Await(awaitCtx(t), res.Token); err != nil {
				t.Fatal(err)
			}
			if calls.Load() < 2 {
				t.Fatalf("%d deliveries, want the event delivered again", calls.Load())
			}
			got := timers(t, f.cell)["later/deposited/urdrtest.v1.DepositRequest/one"]
			if amount(t, got) != 5 || !got.Due.Equal(first) {
				t.Errorf("timer = %+v, want the first change, due %v", got, first)
			}
		})
	}
}

// A caller that lost an answer repeats its call and learns what happened.
func TestAReservationOutlivesALostAnswer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, cell := losingTimers(t)
	f.migrate(t)
	due := time.Now().Add(time.Hour)
	r, err := f.deposit.NewReservation(ctx, "bonus")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name              string
		call              func() (urdr.ReservationStatus, error)
		want              urdr.ReservationState
		generation, after uint64
	}{
		{"schedule", func() (urdr.ReservationStatus, error) {
			return f.deposit.ScheduleAt(ctx, r, 0, due, depositReq("1", 5))
		}, urdr.ReservationScheduled, 1, 1},
		{"cancel", func() (urdr.ReservationStatus, error) { return f.deposit.Unschedule(ctx, r, depositReq("1", 5)) }, urdr.ReservationCanceled, 2, 2},
	} {
		cell.left.Store(1)
		_, err := tc.call()
		wantCode(t, err, connect.CodeUnavailable)
		status, err := f.deposit.Reserved(ctx, r, depositReq("1", 5))
		wantStatus(t, "the lookup after the lost "+tc.name, status, err, tc.want, tc.generation, tc.after)
		status, err = tc.call()
		wantStatus(t, "the repeated "+tc.name, status, err, tc.want, tc.generation, tc.after)
	}
}

// An operator decides about the schedules of a restored backup. None of them
// runs before that.
func TestAnOperatorRebooksWhatARestoreHeld(t *testing.T) {
	t.Parallel()
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := t.Context()
		// open has a stream ID that urdr made when it was scheduled.
		bind := func(f *fixture) *urdr.Command[Account, *testv1.NoopRequest] {
			return urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId, func(_ Account, ctx context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
				return urdr.Events(testv1.Opened_builder{Email: urdr.StreamID(ctx)}.AccountEvent()), nil
			}, urdr.WithNewID[*testv1.NoopRequest](urdr.NewID))
		}
		open := bind(r.fixture)
		due := time.Now()
		rebooked, err := scheduleNew(ctx, open, "rebooked", due, &testv1.NoopRequest{})
		if err != nil {
			t.Fatal(err)
		}
		dropped, err := scheduleNew(ctx, r.deposit, "dropped", due, depositReq("dropped", 1))
		if err != nil {
			t.Fatal(err)
		}
		made := schedules(t, r.cell)
		streamID := made[slices.IndexFunc(made, func(s store.Scheduled) bool { return s.Timer.ID == "rebooked" })].Targets[0].ID

		after := r.reopen()
		open = bind(after)
		run(t, after.app)
		ops := operatorClient(t, after.app)
		keys := map[string]string{}
		list, err := ops.ListScheduledCommands(ctx, &urdrv1.ListScheduledCommandsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range list.GetCommands() {
			if !c.GetHeld() || c.GetFiring() {
				t.Errorf("%v, want it held", c)
			}
			keys[c.GetTimerId()] = c.GetKey()
		}

		_, err = ops.RebookScheduledCommand(ctx, urdrv1.RebookScheduledCommandRequest_builder{Key: keys["rebooked"], Evidence: " "}.Build())
		wantCode(t, err, connect.CodeInvalidArgument)
		var successor string
		for range 2 {
			res, err := ops.RebookScheduledCommand(ctx, urdrv1.RebookScheduledCommandRequest_builder{Key: keys["rebooked"], Evidence: "ticket 1"}.Build())
			if err != nil || successor != "" && res.GetKey() != successor || res.GetKey() == keys["rebooked"] {
				t.Fatalf("rebook = %v, %v after %q", res, err, successor)
			}
			successor = res.GetKey()
		}
		if _, err := ops.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: keys["dropped"]}.Build()); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the rebooked command runs on the stream it was scheduled for", func() bool {
			state, version, err := after.accounts.State(ctx, streamID)
			return err == nil && version == 1 && state.Email == streamID
		})
		urdrtest.Settle(t, after.app)

		status, err := open.Reserved(ctx, rebooked, &testv1.NoopRequest{})
		if err != nil || status.State != urdr.ReservationRebooked || status.Rebooked == "" {
			t.Fatalf("the reservation from before = %+v, %v", status, err)
		}
		rebooked.Epoch = status.Rebooked
		status, err = open.Reserved(ctx, rebooked, &testv1.NoopRequest{})
		if err != nil || status.State != urdr.ReservationFired || status.Held {
			t.Errorf("the rebooked reservation = %+v, %v", status, err)
		}
		status, err = after.deposit.Reserved(ctx, dropped, depositReq("dropped", 1))
		if err != nil || status.State != urdr.ReservationCanceled || after.balance(t, "dropped") != 0 {
			t.Errorf("the dropped reservation = %+v, %v", status, err)
		}
		requests, err := ops.ListRequests(ctx, &urdrv1.ListRequestsRequest{})
		if err != nil || !slices.ContainsFunc(requests.GetRequests(), func(r *urdrv1.Request) bool {
			return r.GetKind() == urdrv1.RequestKind_REQUEST_KIND_REBOOK && r.GetName() == keys["rebooked"] && r.GetEvidence() == "ticket 1" && r.GetActor() == "ops"
		}) {
			t.Errorf("requests = %v, %v; want the rebooking with its evidence", requests, err)
		}
	})
}

// A firing that was committed before the backup can have run. Its decision, if
// the backup has it, closes the firing. Otherwise the operator can only give up
// on it.
func TestAnOperatorClosesAFiringFromBeforeARestore(t *testing.T) {
	t.Parallel()
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := t.Context()
		// The process stops after the decision, or before it, with both firings
		// committed.
		stopped := &stopAtDecision{Cell: r.cell, reached: make(chan struct{}, 2)}
		before := newFixtureFor(nil, func() urdr.Cell { return stopped })
		if _, err := scheduleNew(ctx, before.deposit, "ran", time.Now(), depositReq("ran", 1)); err != nil {
			t.Fatal(err)
		}
		runCtx, stop := context.WithCancel(ctx)
		ended := make(chan struct{})
		go func() { defer close(ended); before.app.Run(runCtx) }()
		<-stopped.reached
		stop()
		<-ended
		if _, err := scheduleNew(ctx, before.deposit, "lost", time.Now(), depositReq("lost", 1)); err != nil {
			t.Fatal(err)
		}
		stopped.first.Store(true)
		runCtx, stop = context.WithCancel(ctx)
		ended = make(chan struct{})
		go func() { defer close(ended); before.app.Run(runCtx) }()
		<-stopped.reached
		stop()
		<-ended

		after := r.reopen()
		run(t, after.app)
		ops := operatorClient(t, after.app)
		held := firings(t, after.cell)
		if len(held) != 2 || !held[0].Held || !held[1].Held {
			t.Fatalf("firings = %+v, want two that are held", held)
		}
		for _, sc := range held {
			_, err := ops.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: sc.Key}.Build())
			wantCode(t, err, connect.CodeFailedPrecondition)
			res, err := ops.RebookScheduledCommand(ctx, urdrv1.RebookScheduledCommandRequest_builder{Key: sc.Key, Evidence: "ticket 2"}.Build())
			if sc.Timer.ID == "ran" {
				if err != nil || res.GetKey() != "" {
					t.Errorf("rebooking what ran = %v, %v; want it closed", res, err)
				}
				continue
			}
			wantCode(t, err, connect.CodeFailedPrecondition)
			if _, err := ops.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: sc.Key, GiveUp: true}.Build()); err != nil {
				t.Error(err)
			}
		}
		urdrtest.Settle(t, after.app)
		if ran, lost := after.balance(t, "ran"), after.balance(t, "lost"); ran != 1 || lost != 0 || len(schedules(t, after.cell)) != 0 {
			t.Errorf("balances %d and %d with %d left, want only the decided command to have run", ran, lost, len(schedules(t, after.cell)))
		}
	})
}

// stopAtDecision keeps the answer of a decision until its caller gives up. With
// first set, it does so before the decision on the account "lost", and says
// nothing about the others, which are tried again.
type stopAtDecision struct {
	urdr.Cell
	first   atomic.Bool
	reached chan struct{}
}

func (c *stopAtDecision) LookupDecision(ctx context.Context, r *urdrv1.LookupDecisionRequest) (*urdrv1.LookupDecisionResponse, error) {
	if c.first.Load() && r.GetStreamId() != "lost" {
		return nil, connect.NewError(connect.CodeUnavailable, "no answer")
	}
	return c.Cell.LookupDecision(ctx, r)
}

func (c *stopAtDecision) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	if c.first.Load() && r.GetStreamId() != "lost" {
		return nil, connect.NewError(connect.CodeUnavailable, "no answer")
	}
	if !c.first.Load() {
		if _, err := c.Cell.CommitDecision(ctx, r); err != nil {
			return nil, err
		}
	}
	c.reached <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}

// An operator ends the attempts of a command that no process can run.
func TestAnOperatorGivesUpOnAFiring(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	var attempts atomic.Int32
	broken := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(context.Context, *testv1.LimitedDepositRequest) (limit, error) {
			attempts.Add(1)
			return limit{}, errors.New("the input is gone")
		}, depositUpTo)
	f.migrate(t)
	r, err := scheduleNew(ctx, broken, "bonus", time.Now(), limitedReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	run(t, f.app)
	eventually(t, "an attempt is put off", func() bool {
		all := firings(t, f.cell)
		return len(all) == 1 && all[0].Attempts > 0
	})
	ops := operatorClient(t, f.app)
	key := firings(t, f.cell)[0].Key
	give := func(giveUp bool) error {
		_, err := ops.CancelScheduledCommand(ctx, urdrv1.CancelScheduledCommandRequest_builder{Key: key, GiveUp: giveUp}.Build())
		return err
	}
	wantCode(t, give(false), connect.CodeFailedPrecondition)
	if err := give(true); err != nil {
		t.Fatal(err)
	}
	wantCode(t, give(true), connect.CodeNotFound)
	status, err := broken.Reserved(ctx, r, limitedReq("1", 5))
	wantStatus(t, "the reservation", status, err, urdr.ReservationGivenUp, 2, 2)
	if got := scheduled(t, f); got != 0 {
		t.Errorf("%d commands are left", got)
	}
}

// A committed timer may lose its answer. Redelivery runs the Action again
// under a fresh grant but must schedule the choice saved by the first grant.
func TestActionStepFixesATimerAcrossLostAnswers(t *testing.T) {
	t.Parallel()
	f, cell := losingTimers(t)
	cell.left.Store(1)
	var deliveries, choices atomic.Int32
	action := urdr.NewAction(f.app, "orders")
	urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "remind", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		deliveries.Add(1)
		cmd, err := urdr.StepResult(ctx, a, "amount", func(ctx context.Context) (*testv1.DepositRequest, error) {
			if err := f.deposit.Schedule(ctx, a, "nested", a.RecordedAt.Add(time.Hour), depositReq("bad", 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				return nil, errors.New("nested schedule did not fail")
			}
			return depositReq("target", int64(choices.Add(1))), nil
		})
		if err != nil {
			return err
		}
		return f.deposit.Schedule(ctx, a, "once", a.RecordedAt.Add(time.Hour), cmd)
	})
	f.migrate(t)
	run(t, f.app)
	out := depositsToA(t, f, 1)
	if err := action.Await(awaitCtx(t), out.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if deliveries.Load() < 2 || choices.Load() != 1 {
		t.Fatalf("%d deliveries and %d choices", deliveries.Load(), choices.Load())
	}
	got := timers(t, f.cell)
	if len(got) != 1 || amount(t, got["remind/urdrtest.v1.DepositRequest/once"]) != 1 {
		t.Fatalf("timers: %v", got)
	}
}
