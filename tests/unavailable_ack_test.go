package urdr_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// restartingCell refuses the first calls that end a lease, as while the Cell
// server restarts. With lost, the first one arrives and only its answer does not.
type restartingCell struct {
	urdr.Cell
	timers bool // Refuses the end of a timer's attempt, and otherwise that of a grant.
	lost   bool
	calls  atomic.Int32
}

func restarting[R, T any](c *restartingCell, ctx context.Context, r R, call func(context.Context, R) (T, error)) (out T, err error) {
	n := c.calls.Add(1)
	if n > 3 {
		return call(ctx, r)
	}
	if n == 1 && c.lost {
		if _, err := call(ctx, r); err != nil {
			return out, err
		}
	}
	return out, connect.NewError(connect.CodeUnavailable, "the server restarts")
}

// lostTakeCell loses the answer of the first calls that take a lease: the first
// two of them reach the Cell, and the third does not.
type lostTakeCell struct {
	urdr.Cell
	taken, calls atomic.Int32
}

func lostTake[R, T any](c *lostTakeCell, ctx context.Context, r R, call func(context.Context, R) (T, error), takes func(T) bool) (out T, err error) {
	unavailable := connect.NewError(connect.CodeUnavailable, "the server restarts")
	if c.taken.Load() == 2 && c.calls.CompareAndSwap(0, 1) {
		return out, unavailable
	}
	res, err := call(ctx, r)
	if err != nil || !takes(res) || c.taken.Add(1) > 2 {
		return res, err
	}
	return out, unavailable
}

func (c *lostTakeCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	return lostTake(c, ctx, r, c.Cell.PullDelivery, func(d *v.PullDeliveryResponse) bool { return d.GetGrant().GetGrantId() != "" })
}

// lostClaimCell is lostTakeCell for the attempts of timers.
type lostClaimCell struct{ lostTakeCell }

func (c *lostClaimCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	return c.Cell.PullDelivery(ctx, r)
}

func (c *lostClaimCell) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if !r.HasClaim() {
		return c.Cell.ChangeTimer(ctx, r)
	}
	return lostTake(&c.lostTakeCell, ctx, r, c.Cell.ChangeTimer, func(out *v.ChangeTimerResponse) bool { return out.GetFiringVersion() != 0 })
}

// A process whose request for work was granted, but not answered, gets that work
// when it asks again. It does not wait until the lease is over.
func TestALostAnswerLeavesNoLease(t *testing.T) {
	const most = 5 * time.Second
	for _, over := range []string{"direct", "http"} {
		setup := func(t *testing.T, between func(urdr.Cell) urdr.Cell) *fixture {
			db, open := testCellStore(t, 4, 0)
			c := between(open())
			if over == "http" {
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				srv := httptest.NewServer(cluster.Handler(c))
				t.Cleanup(srv.Close)
				var err error
				if c, err = urdr.Connect(t.Context(), srv.URL, srv.Client()); err != nil {
					t.Fatal(err)
				}
			}
			return newFixtureFor(db, func() urdr.Cell { return c })
		}
		t.Run("events/"+over, func(t *testing.T) {
			t.Parallel()
			cell := new(lostTakeCell)
			f := setup(t, func(c urdr.Cell) urdr.Cell { cell.Cell = c; return cell })
			var handled atomic.Int32
			urdr.On(urdr.NewAction(f.app, "notes"), f.accounts, (*testv1.AccountEvent).GetDeposited, "note", func(context.Context, urdr.ActionContext, *testv1.Deposited) error {
				handled.Add(1)
				return nil
			}, urdr.WithOptionalProcessing())
			f.migrate(t)
			var tokens []string
			for i := range 8 {
				tokens = append(tokens, deposit(t, f, fmt.Sprint(i), 1).Token)
			}
			since := time.Now()
			run(t, f.app)
			for _, token := range tokens {
				eventually(t, "every event is acknowledged", func() bool { return passed(t, f.cell, "notes", token) })
			}
			if took := time.Since(since); took > most {
				t.Errorf("the events waited for %v", took)
			}
			if n := handled.Load(); n != 8 {
				t.Errorf("handled %d times, want 8", n)
			}
			if n := cell.taken.Load(); n < 3 {
				t.Errorf("the Cell gave work %d times", n)
			}
		})
		t.Run("timer/"+over, func(t *testing.T) {
			t.Parallel()
			cell := new(lostClaimCell)
			f := setup(t, func(c urdr.Cell) urdr.Cell { cell.Cell = c; return cell })
			urdr.On(urdr.NewAction(f.app, "notes"), f.accounts, (*testv1.AccountEvent).GetOpened, "note", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
				return f.deposit.Schedule(ctx, a, "fill", time.Now(), depositReq(a.ID, 7))
			}, urdr.WithOptionalProcessing())
			f.migrate(t)
			if _, err := f.open.Execute(t.Context(), openReq("a", "a@example.com")); err != nil {
				t.Fatal(err)
			}
			since := time.Now()
			run(t, f.app)
			done := func() bool { return f.balance(t, "a") == 7 }
			eventually(t, "the command runs", func() bool { return done() || time.Since(since) > most })
			if !done() {
				t.Errorf("the command has not run within %v", most)
			}
			if n := cell.taken.Load(); n < 3 {
				t.Errorf("the Cell gave the attempt %d times", n)
			}
		})
	}
}

func (c *restartingCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if c.timers {
		return c.Cell.Ack(ctx, r)
	}
	return restarting(c, ctx, r, c.Cell.Ack)
}

func (c *restartingCell) ReleaseGrant(ctx context.Context, r *v.ReleaseGrantRequest) (*v.ReleaseGrantResponse, error) {
	return restarting(c, ctx, r, c.Cell.ReleaseGrant)
}

func (c *restartingCell) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if !c.timers || !r.HasSettle() {
		return c.Cell.ChangeTimer(ctx, r)
	}
	return restarting(c, ctx, r, c.Cell.ChangeTimer)
}

// A Cell server that restarts while a process ends its work does not leave a
// lease that keeps the work from every process until it is over.
func TestARestartingCellServerLeavesNoLease(t *testing.T) {
	const most = 5 * time.Second // A lease lasts for 10 s, and that of a timer for a minute.
	for _, over := range []string{"direct", "http"} {
		for _, lost := range []bool{false, true} {
			name := over
			if lost {
				name += " with a lost answer"
			}
			setup := func(t *testing.T) (f, other *fixture, cell *restartingCell) {
				db, another := testCellStore(t, 1, 0)
				cell = &restartingCell{Cell: another(), lost: lost}
				var c urdr.Cell = cell
				if over == "http" {
					if err := c.Migrate(t.Context()); err != nil {
						t.Fatal(err)
					}
					srv := httptest.NewServer(cluster.Handler(cell))
					t.Cleanup(srv.Close)
					var err error
					if c, err = urdr.Connect(t.Context(), srv.URL, srv.Client()); err != nil {
						t.Fatal(err)
					}
				}
				return newFixtureFor(db, func() urdr.Cell { return c }), newFixtureFor(db, another), cell
			}
			soon := func(t *testing.T, what string, done func() bool) {
				t.Helper()
				since := time.Now()
				eventually(t, what, func() bool { return done() || time.Since(since) > most })
				if !done() {
					t.Errorf("not within %v: %s", most, what)
				}
			}
			t.Run("ack/"+name, func(t *testing.T) {
				t.Parallel()
				f, other, cell := setup(t)
				var handled atomic.Int32
				urdr.On(urdr.NewAction(f.app, "notes"), f.accounts, (*testv1.AccountEvent).GetDeposited, "note", func(context.Context, urdr.ActionContext, *testv1.Deposited) error {
					handled.Add(1)
					return nil
				}, urdr.WithOptionalProcessing())
				f.migrate(t)
				token := deposit(t, f, "a", 1).Token
				run(t, f.app)
				soon(t, "the event is acknowledged", func() bool { return passed(t, other.cell, "notes", token) })
				token = deposit(t, f, "a", 1).Token
				soon(t, "the next event is acknowledged", func() bool { return passed(t, other.cell, "notes", token) })
				if n := handled.Load(); n != 2 {
					t.Errorf("handled %d times, want 2", n)
				}
				if n := cell.calls.Load(); n < 4 {
					t.Errorf("%d calls", n)
				}
			})
			t.Run("release/"+name, func(t *testing.T) {
				t.Parallel()
				f, other, cell := setup(t)
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				for _, fx := range []*fixture{f, other} {
					urdr.On(urdr.NewAction(fx.app, "notes"), fx.accounts, (*testv1.AccountEvent).GetDeposited, "note", func(ctx context.Context, _ urdr.ActionContext, _ *testv1.Deposited) error {
						if fx == f {
							stop()
							return ctx.Err()
						}
						return nil
					}, urdr.WithOptionalProcessing())
				}
				f.migrate(t)
				token := deposit(t, other, "a", 1).Token
				wait := runContext(ctx, t, f.app)
				<-ctx.Done()
				wait()
				if n := cell.calls.Load(); n < 4 {
					t.Errorf("%d calls", n)
				}
				run(t, other.app)
				soon(t, "another process handles the event", func() bool { return passed(t, other.cell, "notes", token) })
			})
			t.Run("timer/"+name, func(t *testing.T) {
				t.Parallel()
				f, _, cell := setup(t)
				purses := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "purse")
				var tries atomic.Int32
				fill := urdr.NewCommand(purses, (*testv1.LimitedDepositRequest).GetAccountId, func(_ Account, _ context.Context, r *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
					if tries.Add(1) == 1 {
						return nil, connect.NewError(connect.CodeUnavailable, "not yet")
					}
					return urdr.Events(testv1.Deposited_builder{Amount: r.GetAmount()}.AccountEvent()), nil
				})
				urdr.On(urdr.NewAction(f.app, "notes"), f.accounts, (*testv1.AccountEvent).GetDeposited, "note", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
					return fill.Schedule(ctx, a, "fill", time.Now(), limitedReq("a", 1))
				}, urdr.WithOptionalProcessing())
				cell.timers = true
				f.migrate(t)
				deposit(t, f, "a", 1)
				run(t, f.app)
				soon(t, "the command runs again", func() bool { return tries.Load() > 1 })
			})
		}
	}
}

// stuckCell never ends the lease of one event or timer, the first that it sees.
type stuckCell struct {
	urdr.Cell
	timers bool
	first  atomic.Pointer[string]
	calls  atomic.Int32
}

func (c *stuckCell) stuck(id string) error {
	c.first.CompareAndSwap(nil, &id)
	if *c.first.Load() != id {
		return nil
	}
	c.calls.Add(1)
	return connect.NewError(connect.CodeUnavailable, "a part of the Cell is down")
}

func (c *stuckCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if !c.timers {
		if err := c.stuck(r.GetGrantId()); err != nil {
			return nil, err
		}
	}
	return c.Cell.Ack(ctx, r)
}

func (c *stuckCell) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	if c.timers && r.HasSettle() {
		if err := c.stuck(r.GetSettle().GetOperationId()); err != nil {
			return nil, err
		}
	}
	return c.Cell.ChangeTimer(ctx, r)
}

// While one lease cannot be ended, the same worker goes on with other work.
func TestALeaseThatCannotBeEndedHoldsUpNothingElse(t *testing.T) {
	const most = 5 * time.Second
	for _, timers := range []bool{false, true} {
		t.Run(map[bool]string{false: "events", true: "timers"}[timers], func(t *testing.T) {
			t.Parallel()
			db, open := testCellStore(t, 4, 0)
			cell := &stuckCell{Cell: open(), timers: timers}
			f := newFixtureFor(db, func() urdr.Cell { return cell })
			const all = 8
			var handled atomic.Int32
			urdr.On(urdr.NewAction(f.app, "notes", urdr.WithWorkers(1)), f.accounts, (*testv1.AccountEvent).GetOpened, "note", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
				if timers {
					return f.deposit.Schedule(ctx, a, "fill/"+a.ID, time.Now(), depositReq(a.ID, 7))
				}
				handled.Add(1)
				return nil
			}, urdr.WithOptionalProcessing())
			f.migrate(t)
			for i := range all {
				if _, err := f.open.Execute(t.Context(), openReq(fmt.Sprint(i), fmt.Sprint(i, "@example.com"))); err != nil {
					t.Fatal(err)
				}
			}
			run(t, f.app)
			count := func() int {
				if !timers {
					return int(handled.Load())
				}
				n := 0
				for i := range all {
					if f.balance(t, fmt.Sprint(i)) == 7 {
						n++
					}
				}
				return n
			}
			since := time.Now()
			eventually(t, "the others are done", func() bool { return count() == all || time.Since(since) > most })
			if n := count(); n != all {
				t.Errorf("%d of %d done within %v", n, all, most)
			}
			eventually(t, "the call is repeated", func() bool { return cell.calls.Load() > 2 })
		})
	}
}
