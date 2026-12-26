package urdr_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// held is a deposit command whose Load waits for a go-ahead on each run:
// it sends the account's id on started, then returns what release sends
// (nil to go on, an error for an outage).
type held struct {
	cmd     *urdr.Command[Account, *testv1.LimitedDepositRequest]
	started chan string
	release chan error
}

func newHeld(f *fixture) *held {
	h := &held{started: make(chan string), release: make(chan error)}
	h.cmd = urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(ctx context.Context, cmd *testv1.LimitedDepositRequest) (limit, error) {
			h.started <- cmd.GetAccountId()
			if err := <-h.release; err != nil {
				return limit{}, err
			}
			return limit{Max: 1 << 40}, nil
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.LimitedDepositRequest]("test"))
	return h
}

// wait waits until the command's run for the account loads its input.
func (h *held) wait(t *testing.T, account string) {
	t.Helper()
	select {
	case got := <-h.started:
		if got != account {
			t.Fatalf("a run for %s started, want %s", got, account)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("no run for %s started", account)
	}
}

// finish ends the run that waits. After an error it also lets the next attempt
// succeed.
func (h *held) finish(t *testing.T, account string, err error) {
	t.Helper()
	h.release <- err
	if err != nil {
		h.wait(t, account)
		h.release <- nil
	}
}

// fireNext makes the scheduler finish what it fires now: it runs the
// scheduled commands one at a time, so once a command scheduled after it
// ran, the run is over, clearing or putting off its command included.
func fireNext(t *testing.T, f *fixture, account string) {
	t.Helper()
	if _, err := scheduleNew(t.Context(), f.deposit, "after-"+account, time.Now(), depositReq(account, 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the command scheduled next runs", func() bool { return f.balance(t, account) == 1 })
}

// A request schedules another command under the name of one that runs. The
// first one, failing or succeeding, neither puts off nor clears the second, and
// a cancellation that came too late says so and does not end the attempts.
func TestARunLeavesTheScheduleThatReplacedItAlone(t *testing.T) {
	t.Parallel()
	for _, outcome := range []struct {
		name string
		err  error
	}{{"fails", outage}, {"succeeds", nil}} {
		t.Run(outcome.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newFixture(t)
			h := newHeld(f)
			f.migrate(t)
			urdrtest.Run(t, f.app)

			first, err := scheduleNew(ctx, h.cmd, "bonus", time.Now(), limitedReq("1", 5))
			if err != nil {
				t.Fatal(err)
			}
			h.wait(t, "1")
			status, err := h.cmd.Unschedule(ctx, first, limitedReq("1", 5))
			wantStatus(t, "a cancellation while it runs", status, err, urdr.ReservationFiring, 2, 2)
			second, err := h.cmd.NewReservation(ctx, "bonus")
			if err != nil {
				t.Fatal(err)
			}
			later := time.Now().Add(time.Hour).Truncate(time.Microsecond)
			status, err = h.cmd.ScheduleAt(ctx, second, status.Current, later, limitedReq("1", 7))
			wantStatus(t, "the next schedule", status, err, urdr.ReservationScheduled, 3, 3)
			h.finish(t, "1", outcome.err)
			fireNext(t, f, "2")

			status, err = h.cmd.Reserved(ctx, first, limitedReq("1", 5))
			wantStatus(t, "the first one", status, err, urdr.ReservationFired, 2, 3)
			if got := f.balance(t, "1"); got != 5 {
				t.Errorf("balance = %d, want 5 from the first one", got)
			}
			// fireNext does not wait until its own command is settled.
			left := slices.DeleteFunc(schedules(t, f.another()), func(sc store.Scheduled) bool { return sc.Timer.ID != "bonus" })
			if len(left) != 1 || left[0].Firing || !left[0].Next.Equal(later) || left[0].Attempts != 0 {
				t.Errorf("schedules = %+v, want the second one due %v, never put off", left, later)
			}
		})
	}
}

// A group's timer replaced or canceled while its command runs: the firing is
// committed, so the command is tried until it runs, and it leaves the new
// command alone.
func TestATimersRunLeavesWhatReplacedOrCanceledItAlone(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		err    error
		cancel bool
	}{
		{"replaced, fails", outage, false},
		{"replaced, succeeds", nil, false},
		{"canceled, fails", outage, true},
		{"canceled, succeeds", nil, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newFixture(t)
			h := newHeld(f)
			later := time.Now().Add(time.Hour).Truncate(time.Microsecond)
			// A deposit on account t sets the timer to deposit on account 1 at once; a
			// withdrawal moves it an hour later, or cancels it.
			reacting.OnEvery(urdr.NewAction(f.app, "bonus"), f.accounts, "bonus", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
				if re.ID != "t" {
					return nil
				}
				switch re.Event.WhichEvent() {
				case testv1.AccountEvent_Deposited_case:
					return h.cmd.Schedule(ctx, re.A, "bonus", time.Now(), limitedReq("1", 5))
				case testv1.AccountEvent_Withdrawn_case:
					if c.cancel {
						return h.cmd.Cancel(ctx, re.A, "bonus")
					}
					return h.cmd.Schedule(ctx, re.A, "bonus", later, limitedReq("1", 7))
				case testv1.AccountEvent_Opened_case, testv1.AccountEvent_MoneyIn_case:
				}
				return nil
			})
			f.migrate(t)
			urdrtest.Run(t, f.app)

			if _, err := f.deposit.Execute(ctx, depositReq("t", 10)); err != nil {
				t.Fatal(err)
			}
			h.wait(t, "1")
			if _, err := f.withdraw.Execute(ctx, withdrawReq("t", 1)); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the group reacts to the withdrawal", func() bool {
				sc, ok := timers(t, f.another())[bonusTimer]
				if c.cancel {
					return !ok
				}
				return ok && amountLimited(t, sc) == 7
			})
			h.finish(t, "1", c.err)
			fireNext(t, f, "2")

			if got := f.balance(t, "1"); got != 5 {
				t.Errorf("balance = %d, want 5 from the committed firing", got)
			}
			got, ok := timers(t, f.another())[bonusTimer]
			switch {
			case c.cancel && ok:
				t.Errorf("the canceled timer is set: %+v", got)
			case !c.cancel && (!ok || amountLimited(t, got) != 7 || !got.Next.Equal(later) || got.Attempts != 0):
				t.Errorf("timer = %+v (set %v), want the new command due %v, never put off", got, ok, later)
			}
		})
	}
}

// amountLimited decodes the limited deposit a timer sends.
func amountLimited(t *testing.T, sc store.Scheduled) int64 {
	t.Helper()
	var d testv1.LimitedDepositRequest
	if err := proto.Unmarshal(sc.Data, &d); err != nil {
		t.Fatal(err)
	}
	return d.GetAmount()
}

const bonusTimer = "bonus/urdrtest.v1.LimitedDepositRequest/bonus"
