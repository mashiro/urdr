package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
)

// restoredWorkCell is the Cell of an App that stays open while an operator restores
// the storage. lost runs after the next commit, whose answer does not arrive.
type restoredWorkCell struct {
	urdr.Cell
	lost func()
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
			connected := func(c urdr.Cell) urdr.Cell {
				if over == "direct" {
					return c
				}
				h := cluster.Handler(c)
				server.Store(&h)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				return remote
			}
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			r := &restore{conn: &restoredWorkCell{Cell: connected(c)}}
			r.fixture = newFixtureFor(nil, func() urdr.Cell { return r.conn })
			r.reopen = sync.OnceValue(func() *fixture {
				after := connected(restart())
				return newFixtureFor(nil, func() urdr.Cell { return after })
			})
			test(t, r)
		})
	}
}

// wantFormer checks that a restore ended the call. That is no decision, so a
// View or a remote caller must not take it for one.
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

// What a handler took before a restore belongs to events that may
// be gone. Neither its own App nor one that was opened later carries it out.
func TestRestoreDropsTheWorkOfTheFormerEpoch(t *testing.T) {
	type work struct {
		*restore
		ended chan error
	}
	type reaction = reacting.Event[*testv1.AccountEvent]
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
			reacting.OnEvery(urdr.NewAction(w.app, "book"), w.accounts, "book", func(ctx context.Context, r reaction) error {
				return handle(w, func(after *fixture) error { return send(ctx, w, after, r) })
			})
		}
	}
	for name, prepare := range map[string]func(*testing.T, *work){
		"action": func(_ *testing.T, w *work) {
			urdr.On(urdr.NewAction(w.app, "book"), w.accounts, (*testv1.AccountEvent).GetDeposited, "book",
				func(ctx context.Context, _ urdr.ActionContext, _ *testv1.Deposited) error {
					return handle(w, func(*fixture) error {
						_, err := w.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
						return err
					})
				})
		},
		"send": react(func(ctx context.Context, w *work, _ *fixture, r reaction) error {
			return w.deposit.SendAccepted(ctx, r.A, "deposit", depositReq("booked", 1))
		}),
		"step": react(func(ctx context.Context, _ *work, _ *fixture, r reaction) error {
			return urdr.Step(ctx, r.A, "pay", func(context.Context) error { return nil })
		}),
		// The ActionContext knows the epoch without the context of the handler.
		"later App with an ActionContext": react(func(_ context.Context, _ *work, after *fixture, r reaction) error {
			return after.deposit.SendAccepted(context.Background(), r.A, "book", depositReq("booked", 1))
		}),
		// The context knows the epoch without the ActionContext.
		"later App with the context": react(func(ctx context.Context, _ *work, after *fixture, _ reaction) error {
			_, err := after.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
			return err
		}),
		"later App that sends a pair": react(func(ctx context.Context, _ *work, after *fixture, _ reaction) error {
			_, err := newTransfer(after).Execute(ctx, transferReq("booked", "other", 0))
			return err
		}),
	} {
		t.Run(name, func(t *testing.T) {
			onRestore(t, func(t *testing.T, r *restore) {
				w := &work{restore: r, ended: make(chan error, 1)}
				prepare(t, w)
				w.migrate(t)
				deposit(t, w.fixture, "a", 1)
				run(t, w.app)
				select {
				case err := <-w.ended:
					wantFormer(t, "the work", err)
				case <-awaitCtx(t).Done():
					t.Fatal("the work did not end")
				}
				after := w.reopen()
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
		change, err := ops.BeginEmissionChange(ctx, next.app, "2")
		if err != nil {
			t.Fatal(err)
		}
		cell := r.reopen().cell
		opened := func(version string) (*deployment, *urdr.Unique) {
			return release(newFixtureFor(nil, func() urdr.Cell { return cell }), version)
		}
		wantFormer(t, "Complete", change.Complete(ctx))
		_, err = ops.BeginEmissionChange(ctx, next.app, "2")
		wantFormer(t, "BeginEmissionChange", err)
		wantFormer(t, "AbortEmissionChange", ops.AbortEmissionChange(ctx, next.app, "2"))
		wantFormer(t, "CheckEmission", ops.CheckEmission(ctx, next.app))

		later, emails := opened("2")
		if change, err = ops.BeginEmissionChange(ctx, later.app, "2"); err != nil {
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
		if _, err := ops.BeginEmissionChange(ctx, third.app, "3"); err != nil {
			t.Fatal(err)
		}
		if err := ops.AbortEmissionChange(ctx, later.app, "3"); err != nil {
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
