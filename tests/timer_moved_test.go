package urdr_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/engine"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// twoReleases returns a fixture of each release on one Cell. through is what
// the former one has in between, or nil.
func twoReleases(t *testing.T, through func(urdr.Cell) urdr.Cell) (former, next *fixture) {
	t.Helper()
	db, another := testCellStore(t, 1, time.Hour)
	open := another
	if through != nil {
		open = func() urdr.Cell { return through(another()) }
	}
	return newFixtureFor(db, open), newFixtureFor(db, another)
}

func balances(t *testing.T, f *fixture, want map[string]int64) {
	t.Helper()
	for id, amount := range want {
		if got := f.balance(t, id); got != amount {
			t.Errorf("%s has %d, want %d", id, got, amount)
		}
	}
}

func settled(t *testing.T, f *fixture) {
	t.Helper()
	eventually(t, "the command ends", func() bool { return len(schedules(t, f.cell)) == 0 })
}

type scheduler func(ctx context.Context) error

// A release runs what another one scheduled on the streams that it chooses
// itself, as it does with a new request. Its handler never gets the state of a
// stream that its own binding does not name.
func TestADueCommandRunsOnTheStreamsOfTheReleaseThatRunsIt(t *testing.T) {
	t.Parallel()
	deposits := func(rules string, account func(*testv1.LimitedDepositRequest) string) func(*fixture) scheduler {
		return func(f *fixture) scheduler {
			c := limitedDeposit(f, rules, account)
			return func(ctx context.Context) error {
				_, err := scheduleNew(ctx, c, "due", time.Now(), limitedReq("a", 5))
				return err
			}
		}
	}
	account := (*testv1.LimitedDepositRequest).GetAccountId
	other := func(r *testv1.LimitedDepositRequest) string { return r.GetAccountId() + "-other" }
	transfers := func(bind func(*fixture) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest]) func(*fixture) scheduler {
		return func(f *fixture) scheduler {
			c := bind(f)
			return func(ctx context.Context) error {
				_, err := scheduleNew(ctx, c, "due", time.Now(), transferReq("a", "b", 5))
				return err
			}
		}
	}
	forward := transfers(func(f *fixture) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
		return transferTo(f, "1", (*testv1.TransferRequest).GetToId)
	})
	elsewhere := transfers(func(f *fixture) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
		return transferTo(f, "2", func(*testv1.TransferRequest) string { return "c" })
	})
	reversed := transfers(func(f *fixture) *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest] {
		return urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetToId, f.accounts, (*testv1.TransferRequest).GetFromId,
			func(s urdr.Both[Account, Account], ctx context.Context, r *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				from, to, err := transfer(urdr.Both[Account, Account]{A: s.B, B: s.A}, ctx, r)
				return to, from, err
			}, urdr.WithTargetRules[*testv1.TransferRequest]("2"))
	})
	withdrawal := func(f *fixture) scheduler {
		c := urdr.NewCommand(f.accounts, (*testv1.TransferRequest).GetFromId, func(_ Account, _ context.Context, r *testv1.TransferRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.Withdrawn_builder{Amount: r.GetAmount()}.AccountEvent()), nil
		})
		return func(ctx context.Context) error {
			_, err := scheduleNew(ctx, c, "due", time.Now(), transferReq("a", "b", 5))
			return err
		}
	}
	for _, c := range []struct {
		name         string
		former, next func(*fixture) scheduler
		want         map[string]int64
	}{
		{"other rules for the same stream", deposits("1", account), deposits("2", account), map[string]int64{"a": 15}},
		{"another stream", deposits("1", account), deposits("2", other), map[string]int64{"a": 10, "a-other": 5}},
		{"another stream under the same rules", deposits("1", account), deposits("1", other), map[string]int64{"a": 10, "a-other": 5}},
		{"the streams in another order", forward, reversed, map[string]int64{"a": 5, "b": 5}},
		{"another one of the two streams", forward, elsewhere, map[string]int64{"a": 5, "b": 0, "c": 5}},
		{"a second stream", withdrawal, forward, map[string]int64{"a": 5, "b": 5}},
		{"one stream less", forward, withdrawal, map[string]int64{"a": 5, "b": 0}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			former, next := twoReleases(t, nil)
			schedule := c.former(former)
			c.next(next)
			next.migrate(t)
			depositsToA(t, next, 10)
			if err := schedule(t.Context()); err != nil {
				t.Fatal(err)
			}
			run(t, next.app)
			settled(t, next)
			balances(t, next, c.want)
		})
	}
}

// lostAnswers commits, but lets the process know nothing about it.
type lostAnswers struct {
	urdr.Cell
	lost atomic.Bool
}

func (c *lostAnswers) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	if _, err := c.Cell.CommitDecision(ctx, r); err != nil {
		return nil, err
	}
	c.lost.Store(true)
	return nil, connect.NewError(connect.CodeUnavailable, "the answer is lost")
}

func (c *lostAnswers) LookupDecision(ctx context.Context, r *urdrv1.LookupDecisionRequest) (*urdrv1.LookupDecisionResponse, error) {
	if !c.lost.Load() {
		return c.Cell.LookupDecision(ctx, r)
	}
	return nil, connect.NewError(connect.CodeUnavailable, "the answer is lost")
}

// The former release decided the command, and nobody knows it. The next one
// chooses another stream, and must not decide it a second time there.
func TestACommandThatAnotherReleaseDecidedDoesNotRunAgain(t *testing.T) {
	t.Parallel()
	former, next := twoReleases(t, func(c urdr.Cell) urdr.Cell { return &lostAnswers{Cell: c} })
	c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	limitedDeposit(next, "2", func(*testv1.LimitedDepositRequest) string { return "other" })
	next.migrate(t)
	if _, err := scheduleNew(t.Context(), c, "due", time.Now(), limitedReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	stop := run(t, former.app)
	eventually(t, "the former release decides it and tries again", func() bool {
		left := schedules(t, next.cell)
		return len(left) == 1 && left[0].Attempts > 0 && next.balance(t, "a") == 5
	})
	stop()
	run(t, next.app)
	settled(t, next)
	balances(t, next, map[string]int64{"a": 5, "other": 0})
}

// failingElsewhere binds the command to another stream and lets no attempt
// decide it.
func failingElsewhere(f *fixture, loads *atomic.Int32) {
	urdr.NewCommandWith(f.accounts, func(*testv1.LimitedDepositRequest) string { return "other" },
		func(context.Context, *testv1.LimitedDepositRequest) (limit, error) {
			loads.Add(1)
			return limit{}, outage
		}, depositUpTo, urdr.WithTargetRules[*testv1.LimitedDepositRequest]("2"))
}

// The next release takes the command to its stream and is then rolled back
// before it can decide it. The former one runs it as if nothing had happened.
func TestAMovedCommandGoesBackWithTheRelease(t *testing.T) {
	t.Parallel()
	former, next := twoReleases(t, nil)
	c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	var loads atomic.Int32
	failingElsewhere(next, &loads)
	next.migrate(t)
	if _, err := scheduleNew(t.Context(), c, "due", time.Now(), limitedReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	stop := run(t, next.app)
	eventually(t, "the next release tries it", func() bool { return loads.Load() > 0 })
	stop()
	run(t, former.app)
	settled(t, former)
	balances(t, former, map[string]int64{"a": 5, "other": 0})
}

// The next release takes the command and is rolled back before it can decide it.
// Whatever it chose, the former release goes on as if nothing had happened.
func TestARolledBackReleaseLeavesTheCommandToTheFormerOne(t *testing.T) {
	t.Parallel()
	pay := func(_ Account, _ context.Context, r *testv1.TransferRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.Withdrawn_builder{Amount: r.GetAmount()}.AccountEvent()), nil
	}
	from := (*testv1.TransferRequest).GetFromId
	other := func(*testv1.TransferRequest) string { return "other" }
	never := func(context.Context, *testv1.TransferRequest) (limit, error) { return limit{}, outage }
	payLater := func(s Account, ctx context.Context, r *testv1.TransferRequest, _ limit) ([]*testv1.AccountEvent, error) {
		return pay(s, ctx, r)
	}
	for _, c := range []struct {
		name string
		req  *testv1.TransferRequest
		next func(*fixture)
	}{
		{"it names one stream twice", transferReq("a", "a", 5), func(f *fixture) {
			urdr.NewCommand2(f.accounts, from, f.accounts, (*testv1.TransferRequest).GetToId, transfer)
		}},
		{"it names a stream that no Cell stores", transferReq("a", strings.Repeat("x", 600), 5), func(f *fixture) {
			urdr.NewCommand(f.accounts, (*testv1.TransferRequest).GetToId, pay)
		}},
		{"it knows the command ID", testv1.TransferRequest_builder{FromId: "a", ToId: "b", Amount: 5, CommandId: "id"}.Build(), func(f *fixture) {
			urdr.NewCommandWith(f.accounts, other, never, payLater, urdr.WithTargetRules[*testv1.TransferRequest]("2"),
				urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId))
		}},
		{"it has another stream type", transferReq("a", "b", 5), func(f *fixture) {
			urdr.NewCommandWith(urdr.NewStream[Account, *testv1.AccountEvent](f.app, "purse"), other, never, payLater)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			former, next := twoReleases(t, nil)
			c.next(next)
			cmd := urdr.NewCommand(former.accounts, from, pay)
			former.migrate(t)
			if err := next.app.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := scheduleNew(t.Context(), cmd, "due", time.Now(), c.req); err != nil {
				t.Fatal(err)
			}
			stop := run(t, next.app)
			fireNext(t, next, "after")
			stop()
			run(t, former.app)
			settled(t, former)
			if got := former.balance(t, "a"); got != -5 {
				t.Errorf("a has %d, want -5", got)
			}
		})
	}
}

// While a release takes a command to its stream, that stream cannot be deleted.
// Otherwise the release before it would find neither a decision nor a place for
// one.
func TestAStreamWithAMovedCommandIsNotDeleted(t *testing.T) {
	t.Parallel()
	former, next := twoReleases(t, nil)
	c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	var loads atomic.Int32
	failingElsewhere(next, &loads)
	next.migrate(t)
	if _, err := next.deposit.Execute(t.Context(), depositReq("other", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduleNew(t.Context(), c, "due", time.Now(), limitedReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	stop := run(t, next.app)
	eventually(t, "the next release tries it", func() bool { return loads.Load() > 0 })
	stop()
	wantCode(t, next.accounts.Delete(t.Context(), "other"), connect.CodeFailedPrecondition)
	run(t, former.app)
	settled(t, former)
	balances(t, former, map[string]int64{"a": 5, "other": 1})
	if err := next.accounts.Delete(t.Context(), "other"); err != nil {
		t.Errorf("deleting the stream after the command ended: %v", err)
	}
}

// A new release that makes the ID of a stream makes a new one, and does not take
// the one that the request named for the former release.
func TestAMovedCommandGetsAStreamOfItsOwn(t *testing.T) {
	t.Parallel()
	former, next := twoReleases(t, nil)
	give := func(_ Account, _ context.Context, r *testv1.TransferRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.Deposited_builder{Amount: r.GetAmount()}.AccountEvent()), nil
	}
	c := urdr.NewCommand(former.accounts, (*testv1.TransferRequest).GetFromId, give)
	made := make(chan string, 1)
	urdr.NewCommand(next.accounts, (*testv1.TransferRequest).GetToId, func(a Account, ctx context.Context, r *testv1.TransferRequest) ([]*testv1.AccountEvent, error) {
		made <- urdr.StreamID(ctx)
		return give(a, ctx, r)
	}, urdr.WithNewID[*testv1.TransferRequest](urdr.NewID))
	next.migrate(t)
	if _, err := scheduleNew(t.Context(), c, "due", time.Now(), transferReq("a", "", 5)); err != nil {
		t.Fatal(err)
	}
	run(t, next.app)
	settled(t, next)
	if id := <-made; id == "a" || id == "" || next.balance(t, "a") != 0 || next.balance(t, id) != 5 {
		t.Errorf("the command ran on %q, and a has %d", id, next.balance(t, "a"))
	}
}

// The Cell forgets the outcomes of other commands soon. It keeps the one of a
// firing, so that no release decides the command again.
func TestTheRecordOfAMoveDoesNotExpire(t *testing.T) {
	t.Parallel()
	db, another := testCellStore(t, 1, time.Millisecond)
	former := newFixtureFor(db, another)
	next := newFixtureFor(db, func() urdr.Cell { return &lostAnswers{Cell: another()} })
	c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	limitedDeposit(next, "2", func(*testv1.LimitedDepositRequest) string { return "other" })
	former.migrate(t)
	if _, err := scheduleNew(t.Context(), c, "due", time.Now(), limitedReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	stop := run(t, next.app)
	eventually(t, "the next release decides it and tries again", func() bool {
		left := schedules(t, former.cell)
		return len(left) == 1 && left[0].Attempts > 0 && former.balance(t, "other") == 5
	})
	stop()
	depositsToA(t, former, 1, 1, 1)
	run(t, former.app)
	settled(t, former)
	balances(t, former, map[string]int64{"a": 3, "other": 5})
}

// Two releases can hand a command over any number of times before one decides it,
// such as during a long outage. The next attempt follows all of it.
func TestACommandThatMovedManyTimesStillRuns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	c := limitedDeposit(f, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	f.migrate(t)
	if _, err := scheduleNew(ctx, c, "due", time.Now(), limitedReq("a", 5)); err != nil {
		t.Fatal(err)
	}
	due := schedules(t, f.cell)[0]
	id, err := f.cell.Identity(ctx, &urdrv1.IdentityRequest{})
	if err != nil {
		t.Fatal(err)
	}
	// An even number, so that the last move is back to the stream of f.
	const moves = 100
	from := engine.Moved{Targets: due.Targets, CommandID: due.Key}
	for n := range moves {
		to := engine.Moved{Targets: []store.StreamRef{{Type: "account", ID: "other"}}, CommandID: fmt.Sprintf("%s/%d", due.Key, n+1)}
		if n%2 == 1 {
			to.Targets = due.Targets
		}
		rejection, err := to.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.cell.CommitDecision(ctx, urdrv1.CommitDecisionRequest_builder{
			StreamType: from.Targets[0].Type, StreamId: from.Targets[0].ID, Command: due.Timer.Command, CommandId: from.CommandID, Payload: due.InputDigest,
			Rejection: rejection, Firing: true, Moved: true, RunId: "moves", Source: id.GetSource(), Epoch: id.GetEpoch(),
		}.Build()); err != nil {
			t.Fatal(err)
		}
		from = to
	}
	run(t, f.app)
	settled(t, f)
	balances(t, f, map[string]int64{"a": 5, "other": 0})
}

// Both releases run what either of them scheduled, at the same time. Each
// command takes effect on the stream of one of them.
func TestTwoReleasesRunEachCommandOnce(t *testing.T) {
	t.Parallel()
	former, next := twoReleases(t, nil)
	c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	other := func(r *testv1.LimitedDepositRequest) string { return r.GetAccountId() + "-other" }
	d := limitedDeposit(next, "2", other)
	next.migrate(t)
	run(t, former.app)
	run(t, next.app)
	const each = 50
	for i := range 2 * each {
		id, by := fmt.Sprint("a", i), c
		if i%2 == 1 {
			by = d
		}
		if _, err := scheduleNew(t.Context(), by, id, time.Now(), limitedReq(id, 1)); err != nil {
			t.Fatal(err)
		}
	}
	settled(t, next)
	for i := range 2 * each {
		id := fmt.Sprint("a", i)
		if got := next.balance(t, id) + next.balance(t, id+"-other"); got != 1 {
			t.Errorf("%s has %d, want 1", id, got)
		}
	}
}

// The next release repeats a call that the former one answered, and learns what
// became of it.
func TestARepeatedScheduleKeepsItsAnswerAcrossReleases(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	former, next := twoReleases(t, nil)
	c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	again := limitedDeposit(next, "2", func(*testv1.LimitedDepositRequest) string { return "other" })
	next.migrate(t)
	due := time.Now().Add(time.Hour)
	r, err := scheduleNew(ctx, c, "due", due, limitedReq("a", 5))
	if err != nil {
		t.Fatal(err)
	}
	status, err := again.ScheduleAt(ctx, r, 0, due, limitedReq("a", 5))
	wantStatus(t, "the same call", status, err, urdr.ReservationScheduled, 1, 1)
	_, err = again.ScheduleAt(ctx, r, 0, due, limitedReq("a", 6))
	wantCode(t, err, connect.CodeFailedPrecondition)
}

// withoutAck keeps what the handlers did, but not that they did it.
type withoutAck struct{ urdr.Cell }

func (c withoutAck) Ack(ctx context.Context, r *urdrv1.AckRequest) (*urdrv1.AckResponse, error) {
	if _, err := c.ReleaseGrant(ctx, urdrv1.ReleaseGrantRequest_builder{Subscriber: r.GetSubscriber(), GrantId: r.GetGrantId()}.Build()); err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeUnavailable, "the process stops")
}

// The former release handles an event and stops before that is recorded. The
// next one handles it again and sets the same timer, on the stream that it
// chooses. The first one counts.
func TestAnEventSetsItsTimerAgainInAnotherRelease(t *testing.T) {
	t.Parallel()
	former, next := twoReleases(t, func(c urdr.Cell) urdr.Cell { return withoutAck{c} })
	remind := func(f *fixture, rules string, account func(*testv1.LimitedDepositRequest) string) {
		c := limitedDeposit(f, rules, account)
		urdr.On(urdr.NewAction(f.app, "remind"), f.accounts, (*testv1.AccountEvent).GetDeposited, "remind", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			return c.Schedule(ctx, a, "due", time.Now().Add(time.Hour), limitedReq(a.ID, 5))
		})
	}
	remind(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
	remind(next, "2", func(*testv1.LimitedDepositRequest) string { return "other" })
	next.migrate(t)
	res := depositsToA(t, next, 10)
	stop := run(t, former.app)
	eventually(t, "the former release sets the timer", func() bool { return len(schedules(t, next.cell)) == 1 })
	stop()
	run(t, next.app)
	eventually(t, "the next release handles the event", func() bool { return passed(t, next.cell, "remind", res.Token) })
	if got := schedules(t, next.cell); len(got) != 1 || got[0].Timer.ID != "due" {
		t.Errorf("schedules = %+v, want the one timer", got)
	}
}

// A command that was only moved before the backup has not run. Rebooking must
// not take the record of the move for its decision and end it.
func TestAMovedCommandIsNotTakenForDecidedAfterARestore(t *testing.T) {
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := t.Context()
		open := func() urdr.Cell { return r.cell }
		former, next := newFixtureFor(nil, open), newFixtureFor(nil, open)
		c := limitedDeposit(former, "1", (*testv1.LimitedDepositRequest).GetAccountId)
		var loads atomic.Int32
		failingElsewhere(next, &loads)
		if _, err := scheduleNew(ctx, c, "due", time.Now(), limitedReq("a", 5)); err != nil {
			t.Fatal(err)
		}
		stop := run(t, next.app)
		eventually(t, "the next release tries it", func() bool { return loads.Load() > 0 })
		stop()

		after := r.reopen()
		held := firings(t, after.cell)
		if len(held) != 1 {
			t.Fatalf("firings = %+v, want one", held)
		}
		_, err := operatorClient(t, after.app).RebookScheduledCommand(ctx, urdrv1.RebookScheduledCommandRequest_builder{Key: held[0].Key, Evidence: "ticket"}.Build())
		wantCode(t, err, connect.CodeFailedPrecondition)
		if left := firings(t, after.cell); len(left) != 1 {
			t.Errorf("firings = %+v, want the command that has not run", left)
		}
	})
}
