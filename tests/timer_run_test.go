package urdr_test

import (
	"context"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId))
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

// fireNext makes the scheduler finish what it fires now: it runs the
// scheduled commands one at a time, so once a command scheduled after it
// ran, the run is over, clearing or putting off its command included.
func fireNext(t *testing.T, f *fixture, account string) {
	t.Helper()
	if err := f.deposit.ScheduleAt(t.Context(), "after-"+account, time.Now(), depositReq(account, 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the command scheduled next runs", func() bool { return f.balance(t, account) == 1 })
}

// claimNow makes the scheduled command with the key due at once and
// claims it, as a process about to run it does.
func claimNow(t *testing.T, s store.Store, key string) store.Scheduled {
	t.Helper()
	var past any = time.Now().Add(-time.Second)
	if os.Getenv("URDR_TEST_STORE") == "sqlite" {
		past = time.Now().Add(-time.Second).UnixMicro()
	}
	if _, err := s.DB().ExecContext(t.Context(), `UPDATE urdr_schedule SET retry_at = $1 WHERE key = $2`, past, key); err != nil {
		t.Fatal(err)
	}
	due, _, err := s.Due(t.Context(), 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range due {
		if sc.Key == key {
			return sc
		}
	}
	t.Fatalf("%s is not due", key)
	return store.Scheduled{}
}

// scheduledKey returns the command scheduled under the key, if any.
func scheduledKey(t *testing.T, s store.Store, key string) (store.Scheduled, bool) {
	t.Helper()
	all, err := s.Schedules(t.Context(), store.ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range all {
		if sc.Key == key {
			return sc, true
		}
	}
	return store.Scheduled{}, false
}

// A request cancels a scheduled command while it runs and schedules it
// again under the same id, later: the first run, failing or succeeding,
// neither puts off nor clears the new schedule.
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

			if err := h.cmd.ScheduleAt(ctx, "bonus", time.Now(), limitedReq("1", 5)); err != nil {
				t.Fatal(err)
			}
			h.wait(t, "1")
			if err := h.cmd.Unschedule(ctx, "bonus"); err != nil {
				t.Fatal(err)
			}
			later := time.Now().Add(time.Hour).Truncate(time.Microsecond)
			if err := h.cmd.ScheduleAt(ctx, "bonus", later, limitedReq("1", 5)); err != nil {
				t.Fatal(err)
			}
			h.release <- outcome.err
			fireNext(t, f, "2")

			sc, ok := scheduledKey(t, f.another(), "app/bonus")
			if !ok {
				t.Fatal("the new schedule is gone")
			}
			if !sc.Next.Equal(later) || sc.Attempts != 0 {
				t.Errorf("the new schedule is due %v after %d attempts, want %v and none", sc.Next, sc.Attempts, later)
			}
		})
	}
}

// A reactor's timer replaced or canceled while its command runs: the old
// run, failing or succeeding, leaves the new command alone, and a canceled
// timer's command that fails is not tried again.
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
			urdr.React(urdr.NewReactor(f.app, "bonus"), f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
				if re.ID != "t" {
					return nil
				}
				switch re.Event.WhichEvent() {
				case testv1.AccountEvent_Deposited_case:
					return h.cmd.Schedule(ctx, re, "bonus", time.Now(), limitedReq("1", 5))
				case testv1.AccountEvent_Withdrawn_case:
					if c.cancel {
						return h.cmd.Cancel(ctx, re, "bonus")
					}
					return h.cmd.Schedule(ctx, re, "bonus", later, limitedReq("1", 7))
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
			eventually(t, "the reactor reacts to the withdrawal", func() bool {
				sc, ok := timers(t, f.another())[bonusTimer]
				if c.cancel {
					return !ok
				}
				return ok && amountLimited(t, sc) == 7
			})
			h.release <- c.err
			fireNext(t, f, "2")

			wantBalance := int64(0)
			if c.err == nil {
				wantBalance = 5
			}
			if got := f.balance(t, "1"); got != wantBalance {
				t.Errorf("balance = %d, want %d from the old run", got, wantBalance)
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

// A process whose claim on a scheduled command ran out, while another
// process claimed it, neither clears nor puts off the command when its run
// ends: the process holding the claim does.
func TestARunWhoseClaimRanOutLeavesTheCommandAlone(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	s := f.another()
	if err := s.Schedule(ctx, store.Scheduled{Key: "k", Command: "x.v1.Do", Data: []byte{}, Due: time.Now().Add(-time.Minute)}); err != nil {
		t.Fatal(err)
	}
	first := claimNow(t, s, "k")
	second := claimNow(t, s, "k")
	if err := s.Done(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := s.PutOff(ctx, first); err != nil {
		t.Fatal(err)
	}
	sc, ok := scheduledKey(t, s, "k")
	if !ok || sc.Attempts != 0 || !sc.Next.Equal(second.Claim) {
		t.Fatalf("command = %+v (scheduled %v), want it as the second claim left it", sc, ok)
	}
	if err := s.Done(ctx, second); err != nil {
		t.Fatal(err)
	}
	if _, ok := scheduledKey(t, s, "k"); ok {
		t.Error("the second claim's Done left the command scheduled")
	}
}
