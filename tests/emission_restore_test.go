package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// restoredWorkCell is the Cell of an App that stays open while an operator restores
// the storage. lost runs after the next commit, whose answer does not arrive.
// refused runs when the storage refused what the App writes after a handler,
// whose error nobody gets.
type restoredWorkCell struct {
	urdr.Cell
	lost    func()
	refused atomic.Pointer[func()]
}

func (c *restoredWorkCell) answer(err error) error {
	if err != nil || c.lost == nil {
		return err
	}
	lost := c.lost
	c.lost = nil
	lost()
	return connect.NewError(connect.CodeUnavailable, "the answer got lost")
}

func (c *restoredWorkCell) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	out, err := c.Cell.CommitDecision(ctx, r)
	return out, c.answer(err)
}

func (c *restoredWorkCell) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	out, err := c.Cell.CommitAtomic(ctx, r)
	return out, c.answer(err)
}

func (c *restoredWorkCell) wrote(err error) error {
	if refused := c.refused.Load(); refused != nil && urdr.BeforeRestore(err) {
		(*refused)()
	}
	return err
}

func (c *restoredWorkCell) ChangeTimer(ctx context.Context, r *v.ChangeTimerRequest) (*v.ChangeTimerResponse, error) {
	out, err := c.Cell.ChangeTimer(ctx, r)
	return out, c.wrote(err)
}

func (c *restoredWorkCell) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	out, err := c.Cell.ApplyState(ctx, r)
	return out, c.wrote(err)
}

func (c *restoredWorkCell) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	out, err := c.Cell.ApplyDelivery(ctx, r)
	return out, c.wrote(err)
}

func (c *restoredWorkCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	out, err := c.Cell.Ack(ctx, r)
	return out, c.wrote(err)
}

// restore is an App from before a restore, and the way to one after it.
type restore struct {
	*fixture
	conn *restoredWorkCell
	// reopen restores the storage and opens an App on it. Only the first call
	// restores.
	reopen func() *fixture
}

// onRestore runs a test on a Cell in the process, and on one behind a server
// that starts again after the restore while its client stays connected.
func onRestore(t *testing.T, test func(t *testing.T, r *restore)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			_, c, restart := openTestCell(t, 4, 0, 0)
			var server atomic.Pointer[http.Handler]
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { (*server.Load()).ServeHTTP(w, r) }))
			t.Cleanup(srv.Close)
			ledger := recovery.TimerDirectory(t.TempDir())
			connected := func(c urdr.Cell) urdr.Cell {
				if over == "direct" {
					return urdr.RecordTimers(c, ledger)
				}
				h := cluster.Handler(c)
				server.Store(&h)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				return urdr.RecordTimers(remote, ledger)
			}
			if err := urdr.RecordTimers(c, ledger).Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			r := &restore{conn: &restoredWorkCell{Cell: connected(c)}}
			r.fixture = newFixtureFor(nil, func() urdr.Cell { return r.conn })
			r.reopen = sync.OnceValue(func() *fixture {
				after := connected(restart(ledger))
				return newFixtureFor(nil, func() urdr.Cell { return after })
			})
			test(t, r)
		})
	}
}

// wantFormer checks that a restore ended the call. That is no decision, so a
// timer, a View or a remote caller must not take it for one.
func wantFormer(t *testing.T, what string, err error) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeAborted || !urdr.BeforeRestore(err) {
		t.Errorf("%s: %v, want Aborted because of the restore", what, err)
	}
}

// meanwhile runs once while the first decision of a command is being made.
type meanwhile struct {
	run  func()
	runs atomic.Int32
}

func (m *meanwhile) once() {
	if m.runs.Add(1) == 1 && m.run != nil {
		m.run()
	}
}

func getReq(id string) *testv1.GetAccountRequest {
	return testv1.GetAccountRequest_builder{AccountId: id}.Build()
}

// identified gives the request a command ID, which it does not have.
var identified = urdr.WithCommandID(func(*testv1.GetAccountRequest) string { return "id" }, func(*testv1.GetAccountRequest, string) {})

func double(m *meanwhile) func(Account, context.Context, *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
	return func(a Account, _ context.Context, _ *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
		m.once()
		return urdr.Events(testv1.Deposited_builder{Amount: a.Balance}.AccountEvent()), nil
	}
}

// restoreCommands are commands whose decision depends on the balance of "a".
// Each returns the balance that it tells.
var restoreCommands = map[string]func(*fixture, *meanwhile) func(context.Context) (int64, error){
	"one stream": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m))
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	"with an ID": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m), identified)
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	"speculative": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m), identified)
		return func(ctx context.Context) (int64, error) { return told(c.ExecuteSpeculative(ctx, getReq("a"))) }
	},
	"loaded input": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommandWith(r.accounts, (*testv1.GetAccountRequest).GetAccountId,
			func(ctx context.Context, _ *testv1.GetAccountRequest) (int64, error) {
				a, _, err := r.accounts.State(ctx, "a")
				return a.Balance, err
			},
			func(_ Account, _ context.Context, _ *testv1.GetAccountRequest, balance int64) ([]*testv1.AccountEvent, error) {
				m.once()
				return urdr.Events(testv1.Deposited_builder{Amount: balance}.AccountEvent()), nil
			})
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	"two streams": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand2(r.accounts, (*testv1.TransferRequest).GetFromId, r.accounts, (*testv1.TransferRequest).GetToId,
			func(s urdr.Both[Account, Account], _ context.Context, _ *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
				m.once()
				return urdr.Events(testv1.Deposited_builder{Amount: s.A.Balance}.AccountEvent()), urdr.Events(testv1.Deposited_builder{Amount: s.A.Balance}.AccountEvent()), nil
			})
		return func(ctx context.Context) (int64, error) {
			res, err := c.Execute(ctx, transferReq("a", "b", 0))
			return res.State.A.Balance, err
		}
	},
	// The former events lead to a rejection.
	"rejection": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId,
			func(a Account, _ context.Context, _ *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
				m.once()
				if a.Balance < 30 {
					return nil, connect.NewError(connect.CodeFailedPrecondition, "the balance is too low")
				}
				return urdr.Events(testv1.Deposited_builder{Amount: 30}.AccountEvent()), nil
			}, identified)
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	// The former events lead to no event.
	"nothing": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId,
			func(a Account, _ context.Context, _ *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
				m.once()
				if a.Balance < 30 {
					return nil, nil
				}
				return urdr.Events(testv1.Deposited_builder{Amount: 30}.AccountEvent()), nil
			}, identified)
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	"expected version": func(r *fixture, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m),
			urdr.WithExpectedVersion(func(*testv1.GetAccountRequest) uint64 { return 2 }))
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
}

func told(res urdr.Result[Account], err error) (int64, error) { return res.State.Balance, err }

// repeated is how a command ends that is sent again after a restore.
type repeated struct {
	balance int64
	code    connect.Code
}

// A command that began before a restore ends with an error that is no decision,
// also when its first commit may have succeeded. The caller sends it again to an
// App that was opened after the restore. An ID then finds the first outcome, and
// a business rule still answers as one.
func TestRestoreDuringACommand(t *testing.T) {
	// fresh is for a command that the storage does not have, and saved for one
	// that it has. The balance is 3 before.
	wants := map[string]struct{ fresh, saved repeated }{
		"one stream":       {repeated{6, 0}, repeated{12, 0}},
		"with an ID":       {repeated{6, 0}, repeated{6, 0}},
		"speculative":      {repeated{6, 0}, repeated{6, 0}},
		"loaded input":     {repeated{6, 0}, repeated{12, 0}},
		"two streams":      {repeated{6, 0}, repeated{12, 0}},
		"rejection":        {repeated{3, connect.CodeFailedPrecondition}, repeated{3, connect.CodeFailedPrecondition}},
		"nothing":          {repeated{3, 0}, repeated{3, 0}},
		"expected version": {repeated{6, 0}, repeated{6, connect.CodeAborted}},
	}
	for how, prepare := range map[string]func(t *testing.T, r *restore, m *meanwhile, call func(context.Context) (int64, error)){
		"while it decides": func(_ *testing.T, r *restore, m *meanwhile, _ func(context.Context) (int64, error)) {
			m.run = func() { r.reopen() }
		},
		"after its answer got lost": func(_ *testing.T, r *restore, _ *meanwhile, _ func(context.Context) (int64, error)) {
			r.conn.lost = func() { r.reopen() }
		},
		"after its answer": func(t *testing.T, r *restore, _ *meanwhile, call func(context.Context) (int64, error)) {
			if _, err := call(t.Context()); err != nil && connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal(err)
			}
			r.reopen()
		},
	} {
		for name, bind := range restoreCommands {
			t.Run(how+"/"+name, func(t *testing.T) {
				onRestore(t, func(t *testing.T, r *restore) {
					deposit(t, r.fixture, "a", 1)
					deposit(t, r.fixture, "a", 2)
					m := new(meanwhile)
					call := bind(r.fixture, m)
					prepare(t, r, m, call)
					_, err := call(t.Context())
					wantFormer(t, "the command", err)
					if m.runs.Load() == 0 {
						t.Error("nothing was decided")
					}
					before, want := int64(3), wants[name].fresh
					if how != "while it decides" {
						want = wants[name].saved
						if name != "rejection" && name != "nothing" {
							before = 6
						}
					}
					after := r.reopen()
					if stored := accountBalance(t, after.cell, "a"); stored != before {
						t.Errorf("the balance is %d after the restore, want %d", stored, before)
					}
					got, err := bind(after, new(meanwhile))(t.Context())
					if connect.CodeOf(err) != want.code && (err != nil || want.code != 0) || urdr.BeforeRestore(err) || err == nil && got != want.balance {
						t.Errorf("the command sent again says %d, %v, want %d, %v", got, err, want.balance, want.code)
					}
					if stored := accountBalance(t, after.cell, "a"); stored != want.balance {
						t.Errorf("the balance is %d in the end, want %d", stored, want.balance)
					}
				})
			})
		}
	}
}

// What a handler or a schedule took before a restore belongs to events that may
// be gone. Neither its own App nor one that was opened later carries it out.
func TestRestoreDropsTheWorkOfTheFormerEpoch(t *testing.T) {
	type work struct {
		*restore
		ended chan error
		kept  urdr.Reservation
	}
	type reaction = urdr.Reaction[*testv1.AccountEvent]
	// The first error of a command after the restore ends the test.
	handle := func(w *work, send func(after *fixture) error) error {
		err := send(w.reopen())
		select {
		case w.ended <- err:
		default:
		}
		return err
	}
	react := func(send func(ctx context.Context, w *work, after *fixture, r reaction) error) func(*testing.T, *work) {
		return func(_ *testing.T, w *work) {
			urdr.React(urdr.NewReactor(w.app, "book"), w.accounts, func(ctx context.Context, r reaction) error {
				return handle(w, func(after *fixture) error { return send(ctx, w, after, r) })
			})
		}
	}
	// silent work is written after the handler.
	silent := func(w *work) {
		w.conn.refused.Store(new(func() {
			select {
			case w.ended <- connect.NewError(connect.CodeAborted, "refused"):
			default:
			}
		}))
	}
	// schedule runs decide in a scheduled command that stores an event.
	schedule := func(decide func(context.Context, *work)) func(*testing.T, *work) {
		return func(t *testing.T, w *work) {
			c := urdr.NewCommand(w.accounts, (*testv1.GetAccountRequest).GetAccountId, func(_ Account, ctx context.Context, _ *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
				decide(ctx, w)
				return urdr.Events(testv1.Deposited_builder{Amount: 1}.AccountEvent()), nil
			})
			if _, err := scheduleNew(t.Context(), c, "book", time.Now(), getReq("booked")); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, tc := range map[string]struct {
		prepare func(*testing.T, *work)
		// schedules counts the ones that the work comes from. They need no event.
		schedules int
		silent    bool
	}{
		"action": {prepare: func(_ *testing.T, w *work) {
			urdr.On(urdr.NewAction(w.app, "book"), w.accounts, (*testv1.AccountEvent).GetDeposited, "book",
				func(ctx context.Context, _ urdr.ActionContext, _ *testv1.Deposited) error {
					return handle(w, func(*fixture) error {
						_, err := w.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
						return err
					})
				})
		}},
		"reactor": {prepare: react(func(ctx context.Context, w *work, _ *fixture, r reaction) error {
			return w.deposit.SendAccepted(ctx, r, depositReq("booked", 1))
		})},
		"schedule from outside": {prepare: react(func(ctx context.Context, w *work, _ *fixture, _ reaction) error {
			book := w.kept
			book.Name, book.ID = "book", "book"
			_, err := w.deposit.ScheduleAt(ctx, book, 0, time.Now(), depositReq("booked", 1))
			return err
		})},
		"cancel from outside": {prepare: react(func(ctx context.Context, w *work, _ *fixture, _ reaction) error {
			_, err := w.deposit.Unschedule(ctx, w.kept, depositReq("kept", 1))
			return err
		})},
		"step": {prepare: react(func(ctx context.Context, _ *work, _ *fixture, r reaction) error {
			return urdr.Step(ctx, r, "pay", func(context.Context) error { return nil })
		})},
		"timer": {silent: true, prepare: func(_ *testing.T, w *work) {
			urdr.React(urdr.NewReactor(w.app, "book"), w.accounts, func(ctx context.Context, r reaction) error {
				w.reopen()
				silent(w)
				return w.deposit.Schedule(ctx, r, "book", time.Now(), depositReq("booked", 1))
			})
		}},
		// The storage has the schedule. Its decision comes from before the restore.
		"schedule": {silent: true, schedules: 1, prepare: schedule(func(_ context.Context, w *work) {
			w.reopen()
			silent(w)
		})},
		"schedule that sends to a later App": {schedules: 1, prepare: schedule(func(ctx context.Context, w *work) {
			_ = handle(w, func(after *fixture) error {
				_, err := after.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
				return err
			})
		})},
		// The Cause knows the epoch without the context of the handler.
		"later App with a cause": {prepare: react(func(_ context.Context, _ *work, after *fixture, r reaction) error {
			return after.deposit.SendAccepted(context.Background(), r, depositReq("booked", 1))
		})},
		"later App with a delivery": {prepare: func(_ *testing.T, w *work) {
			urdr.Observe(urdr.NewReactor(w.app, "book"), w.accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				return handle(w, func(after *fixture) error {
					_, _, err := after.deposit.SendDelivery(context.Background(), d, "book", depositReq("booked", 1))
					return err
				})
			})
		}},
		"later App with a batch": {prepare: func(_ *testing.T, w *work) {
			urdr.ObserveBatch(urdr.NewReactor(w.app, "book"), w.accounts, func(_ context.Context, ds []urdr.Delivery[*testv1.AccountEvent]) error {
				return handle(w, func(after *fixture) error {
					_, _, err := after.deposit.SendDelivery(context.Background(), ds[0], "book", depositReq("booked", 1))
					return err
				})
			})
		}},
		// The context knows the epoch without the Cause.
		"later App with the context": {prepare: react(func(ctx context.Context, _ *work, after *fixture, _ reaction) error {
			_, err := after.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
			return err
		})},
		"later App that sends a pair": {prepare: react(func(ctx context.Context, _ *work, after *fixture, _ reaction) error {
			_, err := newTransfer(after).Execute(ctx, transferReq("booked", "other", 0))
			return err
		})},
		"schedule by a later App": {prepare: react(func(ctx context.Context, _ *work, after *fixture, _ reaction) error {
			_, err := scheduleNew(ctx, after.deposit, "book", time.Now(), depositReq("booked", 1))
			return err
		})},
		"cancel by a later App": {prepare: react(func(ctx context.Context, w *work, after *fixture, _ reaction) error {
			_, err := after.deposit.Unschedule(ctx, w.kept, depositReq("kept", 1))
			return err
		})},
	} {
		t.Run(name, func(t *testing.T) {
			onRestore(t, func(t *testing.T, r *restore) {
				w := &work{restore: r, ended: make(chan error, 1)}
				var err error
				if w.kept, err = scheduleNew(t.Context(), w.deposit, "kept", time.Now().Add(time.Hour), depositReq("kept", 1)); err != nil {
					t.Fatal(err)
				}
				if tc.schedules == 0 {
					tc.prepare(t, w)
				}
				w.migrate(t)
				if tc.schedules != 0 {
					tc.prepare(t, w)
				} else {
					deposit(t, w.fixture, "a", 1)
				}
				run(t, w.app)
				select {
				case err := <-w.ended:
					if tc.silent {
						wantCode(t, err, connect.CodeAborted)
					} else {
						wantFormer(t, "the work", err)
					}
				case <-awaitCtx(t).Done():
					t.Fatal("the work did not end")
				}
				after := w.reopen()
				schedules, err := cellstate.Schedules(t.Context(), after.cell, store.ScheduleFilter{})
				if err != nil || len(schedules) != 1+tc.schedules {
					t.Errorf("the restored Cell has the schedules %v, %v, want %d", schedules, err, 1+tc.schedules)
				}
				var steps int
				for j := range after.cell.Shards() {
					if err := cellstate.Walk(t.Context(), after.cell, j, cellstate.StepRoot("book"), func(*v.StateEntry) error { steps++; return nil }); err != nil {
						t.Fatal(err)
					}
				}
				if steps != 0 {
					t.Errorf("the restored Cell has %d steps of an event that it may not have", steps)
				}
				if got := accountBalance(t, after.cell, "booked"); got != 0 {
					t.Errorf("the restored Cell has the booking %d of an event that it may not have", got)
				}
			})
		})
	}
}

// A release goes on with its change of the emission contract after a restore, or
// ends it. The process that began it cannot do either.
func TestRestoreDuringAnEmissionChange(t *testing.T) {
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := awaitCtx(t)
		release := func(f *fixture, version string) (*deployment, *urdr.Unique) {
			d := &deployment{fixture: f}
			return d, d.emails(urdr.WithClaimVersion(version))
		}
		old, _ := release(newFixtureFor(nil, func() urdr.Cell { return r.conn }), "1")
		old.migrate(t)
		if _, err := old.open.Execute(ctx, openReq("a", "a@x")); err != nil {
			t.Fatal(err)
		}
		next, _ := release(r.fixture, "2")
		change, err := next.app.BeginEmissionChange(ctx, "2")
		if err != nil {
			t.Fatal(err)
		}
		cell := r.reopen().cell
		opened := func(version string) (*deployment, *urdr.Unique) {
			return release(newFixtureFor(nil, func() urdr.Cell { return cell }), version)
		}
		wantFormer(t, "Complete", change.Complete(ctx))
		_, err = next.app.BeginEmissionChange(ctx, "2")
		wantFormer(t, "BeginEmissionChange", err)
		wantFormer(t, "AbortEmissionChange", next.app.AbortEmissionChange(ctx, "2"))
		wantFormer(t, "CheckEmission", next.app.CheckEmission(ctx))

		later, emails := opened("2")
		if change, err = later.app.BeginEmissionChange(ctx, "2"); err != nil {
			t.Fatal(err)
		}
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		later.wantOpen(t, "b")
		if id, ok, err := emails.Lookup(ctx, "a@x"); err != nil || !ok || id != "a" {
			t.Errorf("a@x belongs to %q, %v, %v", id, ok, err)
		}
		third, _ := opened("3")
		if _, err := third.app.BeginEmissionChange(ctx, "3"); err != nil {
			t.Fatal(err)
		}
		if err := later.app.AbortEmissionChange(ctx, "3"); err != nil {
			t.Fatal(err)
		}
		later.wantOpen(t, "c")
	})
}

// A handler can send a command to the Cell of another App, which has an epoch
// of its own.
func TestWorkForAnotherCell(t *testing.T) {
	t.Parallel()
	from, to := newFixture(t), newFixture(t)
	to.migrate(t)
	booked := make(chan error, 1)
	urdr.On(urdr.NewAction(from.app, "book"), from.accounts, (*testv1.AccountEvent).GetDeposited, "book",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			_, err := to.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
			select {
			case booked <- err:
			default:
			}
			return err
		})
	from.migrate(t)
	deposit(t, from, "a", 1)
	run(t, from.app)
	if err := <-booked; err != nil {
		t.Fatal(err)
	}
}
