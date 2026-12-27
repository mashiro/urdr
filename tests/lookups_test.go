package urdr_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// countingCell counts the calls that a command makes, and takes some time for
// each.
type countingCell struct {
	urdr.Cell
	delay                          time.Duration
	identity, lookup, read, commit atomic.Int64
}

func (c *countingCell) Identity(ctx context.Context, r *urdrv1.IdentityRequest) (*urdrv1.IdentityResponse, error) {
	c.identity.Add(1)
	return c.Cell.Identity(ctx, r)
}

func (c *countingCell) LookupDecision(ctx context.Context, r *urdrv1.LookupDecisionRequest) (*urdrv1.LookupDecisionResponse, error) {
	c.lookup.Add(1)
	time.Sleep(c.delay)
	return c.Cell.LookupDecision(ctx, r)
}

func (c *countingCell) LookupAtomic(ctx context.Context, r *urdrv1.LookupAtomicRequest) (*urdrv1.LookupAtomicResponse, error) {
	c.lookup.Add(1)
	time.Sleep(c.delay)
	return c.Cell.LookupAtomic(ctx, r)
}

func (c *countingCell) ReadHistory(ctx context.Context, r *urdrv1.ReadHistoryRequest) (*urdrv1.ReadHistoryResponse, error) {
	c.read.Add(1)
	time.Sleep(c.delay)
	return c.Cell.ReadHistory(ctx, r)
}

func (c *countingCell) CommitDecision(ctx context.Context, r *urdrv1.CommitDecisionRequest) (*urdrv1.CommitDecisionResponse, error) {
	c.commit.Add(1)
	time.Sleep(c.delay)
	return c.Cell.CommitDecision(ctx, r)
}

func newCountedFixture(t *testing.T, delay time.Duration) (*fixture, *countingCell) {
	t.Helper()
	base := newFixture(t)
	base.migrate(t)
	c := &countingCell{Cell: base.cell, delay: delay}
	return newFixtureFor(base.db, func() urdr.Cell { return c }), c
}

// TestAWaitAloneLooksNothingUpAgain sends requests to one busy stream. Only a
// copy of a request has a reason to look its outcome up a second time.
func TestAWaitAloneLooksNothingUpAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const callers, each = 16, 5
	for _, streams := range []string{"one stream", "two streams"} {
		t.Run(streams, func(t *testing.T) {
			f, c := newCountedFixture(t, 2*time.Millisecond)
			move := newTransfer(f)
			send := func(id string) error {
				if streams == "one stream" {
					r := depositReq("hot", 1)
					r.SetCommandId(id)
					_, err := f.deposit.Execute(ctx, r)
					return err
				}
				r := transferReq("hot", "other", 0)
				r.SetCommandId(id)
				_, err := move.Execute(ctx, r)
				return err
			}
			run := func(id func(caller, n int) string) {
				var wg sync.WaitGroup
				for caller := range callers {
					wg.Go(func() {
						for n := range each {
							if err := send(id(caller, n)); err != nil {
								t.Error(err)
							}
						}
					})
				}
				wg.Wait()
			}
			run(func(caller, n int) string { return fmt.Sprint(caller, "-", n) })
			if n := c.lookup.Load(); n != callers*each {
				t.Errorf("%d different requests took %d lookups, want one each", callers*each, n)
			}
			before := countEvents(t, f.cell)
			run(func(_, n int) string { return fmt.Sprint("same-", n) })
			if got := countEvents(t, f.cell) - before; streams == "one stream" && got != each {
				t.Errorf("%d requests, each sent %d times, wrote %d events", each, callers, got)
			}
		})
	}
}

// TestAScheduleMovesWithTheStreamFunction schedules a command in a request and
// one for an event. A deployment then changes the function that names the stream,
// and runs both on the streams that it chooses.
func TestAScheduleMovesWithTheStreamFunction(t *testing.T) {
	t.Parallel()
	f := newFixtureFor(testCellStore(t, 1, 0))
	ctx, due := t.Context(), time.Now().Add(2*time.Second)
	bind := func(f *fixture, stream func(*testv1.NoopRequest) string) *urdr.Command[Account, *testv1.NoopRequest] {
		later := urdr.NewCommand(f.accounts, stream, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(testv1.Deposited_builder{Amount: 7}.AccountEvent()), nil
		})
		urdr.On(urdr.NewAction(f.app, "timer", urdr.WithMaxBackoff(20*time.Millisecond)), f.accounts, (*testv1.AccountEvent).GetOpened, "timer/opened",
			func(ctx context.Context, r urdr.ActionContext, _ *testv1.Opened) error {
				return later.Schedule(ctx, r, "later", due, testv1.NoopRequest_builder{AccountId: "timer"}.Build())
			})
		return later
	}
	first := bind(f, (*testv1.NoopRequest).GetAccountId)
	f.migrate(t)
	if _, err := scheduleNew(ctx, first, "request", due, testv1.NoopRequest_builder{AccountId: "request"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, openReq("a", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	stop := run(t, f.app)
	eventually(t, "the event is handled", func() bool { return len(schedules(t, f.cell)) == 2 })
	stop()
	if left := schedules(t, f.cell); len(left) != 2 || left[0].Attempts+left[1].Attempts != 0 {
		t.Fatalf("schedules = %+v, want two that are not due", left)
	}
	next := newFixtureFor(f.db, f.another)
	bind(next, func(r *testv1.NoopRequest) string { return "moved-" + r.GetAccountId() })
	run(t, next.app)
	eventually(t, "the changed function runs both", func() bool { return len(schedules(t, f.cell)) == 0 })
	balances(t, next, map[string]int64{"request": 0, "timer": 0, "moved-request": 7, "moved-timer": 7})
}
