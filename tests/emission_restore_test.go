package urdr_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
	"github.com/mashiro/urdr/store"
)

// restoredCell is a connection whose server can come back on another database.
// read runs with each history that the server returns. lost runs after the
// next commit, whose answer does not arrive.
type restoredCell struct {
	urdr.Cell
	read func(stream string)
	lost func()
}

func (c *restoredCell) answer(err error) error {
	if err != nil || c.lost == nil {
		return err
	}
	lost := c.lost
	c.lost = nil
	lost()
	return connect.NewError(connect.CodeUnavailable, "the answer got lost")
}

func (c *restoredCell) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	out, err := c.Cell.CommitDecision(ctx, r)
	return out, c.answer(err)
}

func (c *restoredCell) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	out, err := c.Cell.CommitAtomic(ctx, r)
	return out, c.answer(err)
}

func (c *restoredCell) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	out, err := c.Cell.ReadHistory(ctx, r)
	if c.read != nil {
		c.read(r.GetStreamId())
	}
	return out, err
}

// restore is an App that stays connected while the Cell goes back to a backup.
// The stream "a" has another balance there at the same version.
type restore struct {
	*fixture
	conn          *restoredCell
	before, after urdr.Cell
}

func onRestore(t *testing.T, test func(t *testing.T, r *restore)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			fill := func(amounts ...int64) urdr.Cell {
				f := newFixtureFor(nil, func() urdr.Cell { return migrated(t) })
				for _, n := range amounts {
					deposit(t, f, "a", n)
				}
				return f.cell
			}
			r := &restore{before: fill(1, 2), after: fill(10, 20)}
			r.conn = &restoredCell{Cell: r.before}
			var cell urdr.Cell = r.conn
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(r.conn))
				t.Cleanup(srv.Close)
				c, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				cell = c
			}
			r.fixture = newFixtureFor(nil, func() urdr.Cell { return cell })
			test(t, r)
		})
	}
}

// notice restores the backup, which a command on another stream finds out. It
// ends too.
func (r *restore) notice(t *testing.T) {
	t.Helper()
	r.conn.Cell = r.after
	_, err := r.deposit.Execute(t.Context(), depositReq("other", 1))
	wantCode(t, err, connect.CodeAborted)
}

// wantBalance checks what the Cell stores, and then what the App goes on with.
func (r *restore) wantBalance(t *testing.T, id string, want int64) {
	t.Helper()
	if got := accountBalance(t, r.after, id); got != want {
		t.Errorf("%s has the balance %d after the restore, want %d", id, got, want)
	}
	for range 2 {
		res := deposit(t, r.fixture, id, 1)
		if stored := accountBalance(t, r.after, id); res.State.Balance != stored {
			t.Errorf("the App goes on with the balance %d of %s, want %d", res.State.Balance, id, stored)
		}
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
var restoreCommands = map[string]func(*restore, *meanwhile) func(context.Context) (int64, error){
	"one stream": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m))
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	"with an ID": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m), identified)
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
	"speculative": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m), identified)
		return func(ctx context.Context) (int64, error) { return told(c.ExecuteSpeculative(ctx, getReq("a"))) }
	},
	"loaded input": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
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
	"two streams": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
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
	"rejection": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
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
	"nothing": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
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
	"expected version": func(r *restore, m *meanwhile) func(context.Context) (int64, error) {
		c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m),
			urdr.WithExpectedVersion(func(*testv1.GetAccountRequest) uint64 { return 2 }))
		return func(ctx context.Context) (int64, error) { return told(c.Execute(ctx, getReq("a"))) }
	},
}

func told(res urdr.Result[Account], err error) (int64, error) { return res.State.Balance, err }

// A command that began before a restore ends with an error and stores nothing in
// the restored Cell, also when nobody has noticed the restore or when its first
// commit may have succeeded. Its caller can repeat it.
func TestRestoreDuringACommand(t *testing.T) {
	for how, prepare := range map[string]func(t *testing.T, r *restore, m *meanwhile){
		"noticed by another command": func(t *testing.T, r *restore, m *meanwhile) { m.run = func() { r.notice(t) } },
		"not noticed":                func(_ *testing.T, r *restore, m *meanwhile) { m.run = func() { r.conn.Cell = r.after } },
		"after its answer got lost":  func(_ *testing.T, r *restore, _ *meanwhile) { r.conn.lost = func() { r.conn.Cell = r.after } },
	} {
		for name, bind := range restoreCommands {
			t.Run(how+"/"+name, func(t *testing.T) {
				onRestore(t, func(t *testing.T, r *restore) {
					m := new(meanwhile)
					call := bind(r, m)
					if _, _, err := r.accounts.State(t.Context(), "a"); err != nil {
						t.Fatal(err)
					}
					prepare(t, r, m)
					got, err := call(t.Context())
					if connect.CodeOf(err) != connect.CodeAborted || !strings.Contains(err.Error(), "restored") {
						t.Errorf("the command says %d, %v, want Aborted", got, err)
					}
					if m.runs.Load() == 0 {
						t.Error("nothing was decided")
					}
					if stored := accountBalance(t, r.after, "a"); stored != 30 {
						t.Errorf("a has the balance %d after the restore, want 30", stored)
					}
					if got, err := call(t.Context()); err != nil || got != 60 {
						t.Errorf("the repeated command says %d, %v, want 60", got, err)
					}
					r.wantBalance(t, "a", 60)
				})
			})
		}
	}
}

// The backup can have the outcome of a command whose answer got lost. The
// repeated command gets it, with the state of the backup.
func TestRestoreThatHasTheLostOutcome(t *testing.T) {
	onRestore(t, func(t *testing.T, r *restore) {
		bind := restoreCommands["with an ID"]
		saved := &restore{fixture: newFixtureFor(nil, func() urdr.Cell { return r.after })}
		if got, err := bind(saved, new(meanwhile))(t.Context()); err != nil || got != 60 {
			t.Fatal(got, err)
		}
		r.conn.lost = func() { r.conn.Cell = r.after }
		call := bind(r, new(meanwhile))
		_, err := call(t.Context())
		wantCode(t, err, connect.CodeAborted)
		if got, err := call(t.Context()); err != nil || got != 60 {
			t.Errorf("the repeated command says %d, %v, want 60", got, err)
		}
		r.wantBalance(t, "a", 60)
	})
}

// What a command or a query has read before a restore must not come back into
// the states that the App keeps after it.
func TestRestoreWhileReading(t *testing.T) {
	for name, read := range map[string]func(context.Context, *restore) error{
		"command": func(ctx context.Context, r *restore) error {
			_, err := r.deposit.Execute(ctx, depositReq("a", 30))
			return err
		},
		"query": func(ctx context.Context, r *restore) error {
			_, _, err := r.accounts.State(ctx, "a")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			onRestore(t, func(t *testing.T, r *restore) {
				deposit(t, r.fixture, "other", 1)
				once := new(meanwhile)
				once.run = func() { r.notice(t) }
				r.conn.read = func(stream string) {
					if stream == "a" {
						once.once()
					}
				}
				if err := read(t.Context(), r); name == "command" {
					wantCode(t, err, connect.CodeAborted)
				} else if err != nil {
					t.Fatal(err)
				}
				if once.runs.Load() == 0 {
					t.Fatal("nothing was read")
				}
				r.wantBalance(t, "a", 30)
			})
		})
	}
}

// The outcome of a retried command can be the same in the backup, while the
// events before it are not.
func TestRestoreBeforeAReplay(t *testing.T) {
	for name, bind := range map[string]func(*fixture) func(context.Context) (int64, error){
		"one stream": func(f *fixture) func(context.Context) (int64, error) {
			return func(ctx context.Context) (int64, error) {
				res, err := f.deposit.Execute(ctx, withID(depositReq("a", 5), "saved"))
				return res.State.Balance, err
			}
		},
		"two streams": func(f *fixture) func(context.Context) (int64, error) {
			move := newTransfer(f)
			return func(ctx context.Context) (int64, error) {
				res, err := move.Execute(ctx, withID(transferReq("a", "b", 1), "saved"))
				return res.State.A.Balance, err
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			onRestore(t, func(t *testing.T, r *restore) {
				want, err := bind(newFixtureFor(nil, func() urdr.Cell { return r.after }))(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				run := bind(r.fixture)
				if _, err := run(t.Context()); err != nil {
					t.Fatal(err)
				}
				r.conn.Cell = r.after
				_, err = run(t.Context())
				wantCode(t, err, connect.CodeAborted)
				if got, err := run(t.Context()); err != nil || got != want {
					t.Errorf("the retried command says %d, %v, want %d", got, err, want)
				}
			})
		})
	}
}

// Work that the App got before a restore belongs to events that may be gone. A
// command from there is not carried out on the restored Cell.
func TestRestoreDropsTheWorkOfTheFormerEpoch(t *testing.T) {
	type work struct {
		*fixture
		// second is another App on the same connection.
		second *fixture
		// restore brings the backup back, which another command finds out.
		restore func()
		ended   chan error
	}
	// The error of a command that ran in a handler ends the test.
	handle := func(w *work, send func() error) error {
		w.restore()
		err := send()
		if err == nil {
			return nil
		}
		select {
		case w.ended <- err:
		default:
		}
		return err
	}
	react := func(send func(context.Context, *work, urdr.Reaction[*testv1.AccountEvent]) error) func(*testing.T, *work) {
		return func(_ *testing.T, w *work) {
			urdr.React(urdr.NewReactor(w.app, "book"), w.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
				return handle(w, func() error { return send(ctx, w, r) })
			})
		}
	}
	for name, prepare := range map[string]func(*testing.T, *work){
		"action": func(t *testing.T, w *work) {
			urdr.On(urdr.NewAction(w.app, "book"), w.accounts, (*testv1.AccountEvent).GetDeposited, "book",
				func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
					return handle(w, func() error {
						_, err := w.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
						return err
					})
				})
		},
		"reactor": react(func(ctx context.Context, w *work, r urdr.Reaction[*testv1.AccountEvent]) error {
			return w.deposit.SendAccepted(ctx, r, depositReq("booked", 1))
		}),
		// The Cause knows the epoch without the context of the handler.
		"reactor without its context": react(func(_ context.Context, w *work, r urdr.Reaction[*testv1.AccountEvent]) error {
			return w.deposit.SendAccepted(context.Background(), r, depositReq("booked", 1))
		}),
		"reactor of another App": react(func(_ context.Context, w *work, r urdr.Reaction[*testv1.AccountEvent]) error {
			return w.second.deposit.SendAccepted(context.Background(), r, depositReq("booked", 1))
		}),
		"delivery without its context": func(t *testing.T, w *work) {
			urdr.Observe(urdr.NewReactor(w.app, "book"), w.accounts, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				return handle(w, func() error {
					_, _, err := w.deposit.SendDelivery(context.Background(), d, "book", depositReq("booked", 1))
					return err
				})
			})
		},
		"batch without its context": func(t *testing.T, w *work) {
			urdr.ObserveBatch(urdr.NewReactor(w.app, "book"), w.accounts, func(_ context.Context, ds []urdr.Delivery[*testv1.AccountEvent]) error {
				return handle(w, func() error {
					_, _, err := w.deposit.SendDelivery(context.Background(), ds[0], "book", depositReq("booked", 1))
					return err
				})
			})
		},
		// The context knows the epoch without the Cause.
		"command of another App": react(func(ctx context.Context, w *work, _ urdr.Reaction[*testv1.AccountEvent]) error {
			_, err := w.second.deposit.Execute(ctx, withID(depositReq("booked", 1), "book"))
			return err
		}),
		"schedule from outside": react(func(ctx context.Context, w *work, _ urdr.Reaction[*testv1.AccountEvent]) error {
			return w.deposit.ScheduleAt(ctx, "book", time.Now(), depositReq("booked", 1))
		}),
		"schedule by another App": react(func(ctx context.Context, w *work, _ urdr.Reaction[*testv1.AccountEvent]) error {
			return w.second.deposit.ScheduleAt(ctx, "book", time.Now(), depositReq("booked", 1))
		}),
		// The backup has another command under the ID.
		"cancel from outside": react(func(ctx context.Context, w *work, _ urdr.Reaction[*testv1.AccountEvent]) error {
			return w.deposit.Unschedule(ctx, "kept")
		}),
		"step": react(func(ctx context.Context, _ *work, r urdr.Reaction[*testv1.AccountEvent]) error {
			return urdr.Step(ctx, r, "pay", func(context.Context) error { return nil })
		}),
		// It is written after the handler.
		"timer": react(func(ctx context.Context, w *work, r urdr.Reaction[*testv1.AccountEvent]) error {
			return w.deposit.Schedule(ctx, r, "book", time.Now(), depositReq("booked", 1))
		}),
		"schedule": func(t *testing.T, w *work) {
			c := urdr.NewCommand(w.accounts, (*testv1.GetAccountRequest).GetAccountId, func(Account, context.Context, *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
				w.restore()
				return urdr.Events(testv1.Deposited_builder{Amount: 1}.AccountEvent()), nil
			})
			if err := c.ScheduleAt(t.Context(), "book", time.Now(), getReq("booked")); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			before, after := cluster.Handler(migrated(t)), migrated(t)
			kept := newFixtureFor(nil, func() urdr.Cell { return after })
			if err := kept.deposit.ScheduleAt(t.Context(), "kept", time.Now().Add(time.Hour), depositReq("kept", 1)); err != nil {
				t.Fatal(err)
			}
			restored := cluster.Handler(after)
			var current atomic.Pointer[http.Handler]
			current.Store(&before)
			w := &work{ended: make(chan error, 1)}
			srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				h := current.Load()
				body, err := io.ReadAll(r.Body)
				if err != nil {
					return // The caller has gone.
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				(*h).ServeHTTP(rw, r)
				// The scheduler writes down how a command went, and a reactor its
				// timers. Nobody gets the error of either.
				if (name == "schedule" || name == "timer") && h == &restored && strings.HasSuffix(r.URL.Path, "/ApplyState") && bytes.Contains(body, []byte("timer/")) {
					select {
					case w.ended <- connect.NewError(connect.CodeAborted, "it is not carried out"):
					default:
					}
				}
			}))
			t.Cleanup(srv.Close)
			cell, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			w.fixture = newFixtureFor(nil, func() urdr.Cell { return cell })
			w.second = newFixtureFor(nil, func() urdr.Cell { return cell })
			w.restore = sync.OnceFunc(func() {
				current.Store(&restored)
				_, err := w.deposit.Execute(context.WithoutCancel(t.Context()), depositReq("other", 1))
				if connect.CodeOf(err) != connect.CodeAborted {
					t.Errorf("the first command after the restore: %v, want Aborted", err)
				}
			})
			if name != "schedule" {
				prepare(t, w)
			}
			w.migrate(t)
			if name == "schedule" {
				prepare(t, w)
			} else {
				deposit(t, w.fixture, "a", 1)
			}
			run(t, w.app)
			select {
			case err := <-w.ended:
				wantCode(t, err, connect.CodeAborted)
			case <-awaitCtx(t).Done():
				t.Fatal("the work did not end")
			}
			schedules, err := cellstate.Schedules(t.Context(), after, store.ScheduleFilter{})
			if err != nil || len(schedules) != 1 {
				t.Errorf("the restored Cell has the schedules %v, %v, want its own", schedules, err)
			}
			var steps int
			for j := range after.Shards() {
				if err := cellstate.Walk(t.Context(), after, j, cellstate.StepRoot("book"), func(*v.StateEntry) error { steps++; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			if steps != 0 {
				t.Errorf("the restored Cell has %d steps of an event that it may not have", steps)
			}
			if got := accountBalance(t, after, "booked"); got != 0 {
				t.Errorf("the restored Cell has the booking %d of an event that it may not have", got)
			}
		})
	}
}

func migrated(t *testing.T) urdr.Cell {
	t.Helper()
	db, another := testStore(t)
	f := newFixtureFor(db, another)
	f.migrate(t)
	return f.cell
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
