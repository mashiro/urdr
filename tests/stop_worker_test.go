package urdr_test

import (
	"context"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// stoppingCell calls stop while the Cell works on a delivery.
type stoppingCell struct {
	urdr.Cell
	pulled, acked func()
}

func (c *stoppingCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	out, err := c.Cell.PullDelivery(ctx, r)
	if c.pulled != nil && len(out.GetGrant().GetRecords()) > 0 {
		c.pulled()
	}
	return out, err
}

func (c *stoppingCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if c.acked != nil {
		c.acked()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return c.Cell.Ack(ctx, r)
}

// A process that stops gives its events back, so that the others have them at
// once and not only when its lease is over. What it has handled is done.
func TestAProcessThatStopsGivesItsEventsBack(t *testing.T) {
	for _, during := range []string{"pull", "first", "second", "ack", "skip", "slow", "step"} {
		t.Run(during, func(t *testing.T) {
			for _, over := range []string{"direct", "http"} {
				t.Run(over, func(t *testing.T) {
					t.Parallel()
					db, another := testStore(t)
					ctx, stop := context.WithCancel(t.Context())
					defer stop()
					// Stops the process, and gives the end of its calls time to arrive.
					end := sync.OnceFunc(func() { stop(); time.Sleep(100 * time.Millisecond) })
					between := &stoppingCell{Cell: another()}
					switch during {
					case "pull":
						between.pulled = end
					case "ack":
						between.acked = end
					}
					var cell urdr.Cell = between
					if err := cell.Migrate(ctx); err != nil {
						t.Fatal(err)
					}
					if over == "http" {
						srv := httptest.NewServer(cluster.Handler(cell))
						t.Cleanup(srv.Close)
						var err error
						if cell, err = urdr.Connect(ctx, srv.URL, srv.Client()); err != nil {
							t.Fatal(err)
						}
					}
					stopped := &deployment{fixture: newFixtureFor(db, func() urdr.Cell { return cell })}
					other := &deployment{fixture: newFixtureFor(db, another)}
					handled := 0
					urdr.On(urdr.NewAction(stopped.app, "notes"), stopped.accounts, (*testv1.AccountEvent).GetDeposited, "note", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
						handled++
						switch {
						case during == "first" && handled == 1, during == "second" && handled == 2:
							end()
							return ctx.Err()
						case during == "skip" && handled == 1:
							end()
							return urdr.Skip(ctx.Err())
						case during == "slow" && handled == 1:
							end()
							time.Sleep(3500 * time.Millisecond) // It does not look at its context.
						case during == "step" && handled == 1:
							if err := urdr.Step(ctx, a, "call", func(context.Context) error { return nil }); err != nil {
								return err
							}
							end()
						}
						stopped.note(a.ID)
						return nil
					}, urdr.WithOptionalProcessing())
					urdr.On(urdr.NewAction(other.app, "notes"), other.accounts, (*testv1.AccountEvent).GetDeposited, "note", func(_ context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
						other.note(a.ID)
						return nil
					}, urdr.WithOptionalProcessing())
					stopped.migrate(t)
					// One stream, so that one grant has both events.
					want := []string{"a", "a"}
					var token string
					for range want {
						token = deposit(t, other.fixture, "a", 1).Token
					}
					wait := runContext(ctx, t, stopped.app)
					<-ctx.Done()
					wait()
					if n := countState(t, other.cell, "step/"); n != 0 {
						t.Errorf("the process left %d steps", n)
					}
					since := time.Now()
					run(t, other.app)
					eventually(t, "every event is acknowledged", func() bool {
						return passed(t, other.cell, "notes", token) || time.Since(since) > 5*time.Second
					})
					if took := time.Since(since); took > 5*time.Second {
						t.Errorf("the others wait longer than %v", took)
					}
					if got := append(stopped.notes(), other.notes()...); !slices.Equal(got, want) {
						t.Errorf("handled %q, want %q", got, want)
					}
				})
			}
		})
	}
}

// ackedCell keeps how far the grants were acknowledged.
type ackedCell struct {
	urdr.Cell
	through chan string
}

func (c *ackedCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	out, err := c.Cell.Ack(ctx, r)
	if err == nil {
		c.through <- r.GetThroughPosition()
	}
	return out, err
}

// A batch that the stop cuts off is not handled, but the events before it are.
func TestAStoppedBatchLeavesOnlyItsOwnEvents(t *testing.T) {
	t.Parallel()
	db, another := testCellStore(t, 1, time.Hour)
	acks := &ackedCell{Cell: another(), through: make(chan string, 10)}
	f := newFixtureFor(db, func() urdr.Cell { return acks })
	purses := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "purse")
	fill := urdr.NewCommand(purses, (*testv1.LimitedDepositRequest).GetAccountId, func(_ Account, _ context.Context, r *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.Deposited_builder{Amount: r.GetAmount()}.AccountEvent()), nil
	})
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	urdr.ObserveBatch(urdr.NewView(f.app, "batches"), f.accounts, func(ctx context.Context, _ []urdr.Delivery[*testv1.AccountEvent]) error {
		stop()
		return ctx.Err()
	})
	f.migrate(t)
	first, err := fill.Execute(t.Context(), limitedReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	deposit(t, f, "a", 1)
	wait := runContext(ctx, t, f.app)
	<-ctx.Done()
	wait()
	select {
	case got := <-acks.through:
		if want := endOf(t, first.Token); got != want {
			t.Errorf("acknowledged through %q, want %q", got, want)
		}
	default:
		t.Error("nothing is acknowledged")
	}
}

// A process that stops while it runs a scheduled command leaves it to the others
// at once, and not only when the lease of its attempt is over.
func TestAProcessThatStopsGivesItsScheduledCommandBack(t *testing.T) {
	t.Parallel()
	for _, during := range []string{"claim", "run"} {
		t.Run(during, func(t *testing.T) {
			t.Parallel()
			db, another := testCellStore(t, 1, time.Hour)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			stopped := newFixtureFor(db, func() urdr.Cell {
				c := &stoppedClaim{Cell: another()}
				if during == "claim" {
					c.claimed = stop
				}
				return c
			})
			other := newFixtureFor(db, another)
			c := urdr.NewCommandWith(stopped.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
				func(ctx context.Context, _ *testv1.LimitedDepositRequest) (limit, error) {
					stop()
					<-ctx.Done()
					return limit{}, ctx.Err()
				}, depositUpTo)
			limitedDeposit(other, "1", (*testv1.LimitedDepositRequest).GetAccountId)
			other.migrate(t)
			if _, err := scheduleNew(t.Context(), c, "due", time.Now(), limitedReq("a", 5)); err != nil {
				t.Fatal(err)
			}
			wait := runContext(ctx, t, stopped.app)
			<-ctx.Done()
			wait()
			since := time.Now()
			run(t, other.app)
			settled(t, other)
			if took := time.Since(since); took > 5*time.Second || other.balance(t, "a") != 5 {
				t.Errorf("the command ran after %v, and a has %d", took, other.balance(t, "a"))
			}
		})
	}
}

// stoppedClaim stops the process before it learns that it has a firing.
type stoppedClaim struct {
	urdr.Cell
	claimed func()
}

func (c *stoppedClaim) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	out, err := c.Cell.ChangeTimer(ctx, r)
	if err == nil && r.HasClaim() && c.claimed != nil {
		c.claimed()
		time.Sleep(50 * time.Millisecond)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return out, err
}
