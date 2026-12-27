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
	lost  bool
	calls atomic.Int32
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
	}
}

func (c *restartingCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	return restarting(c, ctx, r, c.Cell.Ack)
}

func (c *restartingCell) ReleaseGrant(ctx context.Context, r *v.ReleaseGrantRequest) (*v.ReleaseGrantResponse, error) {
	return restarting(c, ctx, r, c.Cell.ReleaseGrant)
}

// A Cell server that restarts while a process ends its work does not leave a
// lease that keeps the work from every process until it is over.
func TestARestartingCellServerLeavesNoLease(t *testing.T) {
	const most = 5 * time.Second // A lease lasts for 10 s.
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
		}
	}
}

// stuckCell never ends the lease of one event, the first that it sees.
type stuckCell struct {
	urdr.Cell
	first atomic.Pointer[string]
	calls atomic.Int32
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
	if err := c.stuck(r.GetGrantId()); err != nil {
		return nil, err
	}
	return c.Cell.Ack(ctx, r)
}

// While one lease cannot be ended, the same worker goes on with other work.
func TestALeaseThatCannotBeEndedHoldsUpNothingElse(t *testing.T) {
	t.Parallel()
	const most = 5 * time.Second
	db, open := testCellStore(t, 4, 0)
	cell := &stuckCell{Cell: open()}
	f := newFixtureFor(db, func() urdr.Cell { return cell })
	const all = 8
	var handled atomic.Int32
	urdr.On(urdr.NewAction(f.app, "notes", urdr.WithWorkers(1)), f.accounts, (*testv1.AccountEvent).GetOpened, "note", func(context.Context, urdr.ActionContext, *testv1.Opened) error {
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
	since := time.Now()
	eventually(t, "the others are done", func() bool { return handled.Load() == all || time.Since(since) > most })
	if n := handled.Load(); n != all {
		t.Errorf("%d of %d done within %v", n, all, most)
	}
	eventually(t, "the call is repeated", func() bool { return cell.calls.Load() > 2 })
}
