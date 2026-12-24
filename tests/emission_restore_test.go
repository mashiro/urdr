package urdr_test

import (
	"context"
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
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// restoredCell is a connection whose server can come back on another database.
// read runs with each history that the server returns.
type restoredCell struct {
	urdr.Cell
	read func(stream string)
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

// notice restores the backup, which a command on another stream finds out.
func (r *restore) notice(t *testing.T) {
	t.Helper()
	r.conn.Cell = r.after
	if _, err := r.deposit.Execute(t.Context(), depositReq("other", 1)); err != nil {
		t.Fatal(err)
	}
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

// A command that began before a restore must not store what it decided from the
// former events, although another command has already read the new contract.
func TestRestoreDuringADecision(t *testing.T) {
	doubled := func(t *testing.T, r *restore, res urdr.Result[Account], err error) {
		t.Helper()
		if err != nil || res.State.Balance != 60 {
			t.Errorf("the command says %d, %v, want 60", res.State.Balance, err)
		}
		r.wantBalance(t, "a", 60)
	}
	for name, test := range map[string]func(*testing.T, *restore, *meanwhile){
		"one stream": func(t *testing.T, r *restore, m *meanwhile) {
			c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m))
			res, err := c.Execute(t.Context(), getReq("a"))
			doubled(t, r, res, err)
		},
		"speculative": func(t *testing.T, r *restore, m *meanwhile) {
			c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m), identified)
			if _, _, err := r.accounts.State(t.Context(), "a"); err != nil {
				t.Fatal(err)
			}
			res, err := c.ExecuteSpeculative(t.Context(), getReq("a"))
			doubled(t, r, res, err)
		},
		"loaded input": func(t *testing.T, r *restore, m *meanwhile) {
			c := urdr.NewCommandWith(r.accounts, (*testv1.GetAccountRequest).GetAccountId,
				func(ctx context.Context, _ *testv1.GetAccountRequest) (int64, error) {
					a, _, err := r.accounts.State(ctx, "a")
					return a.Balance, err
				},
				func(_ Account, _ context.Context, _ *testv1.GetAccountRequest, balance int64) ([]*testv1.AccountEvent, error) {
					m.once()
					return urdr.Events(testv1.Deposited_builder{Amount: balance}.AccountEvent()), nil
				})
			res, err := c.Execute(t.Context(), getReq("a"))
			doubled(t, r, res, err)
		},
		"two streams": func(t *testing.T, r *restore, m *meanwhile) {
			c := urdr.NewCommand2(r.accounts, (*testv1.TransferRequest).GetFromId, r.accounts, (*testv1.TransferRequest).GetToId,
				func(s urdr.Both[Account, Account], _ context.Context, _ *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
					m.once()
					return urdr.Events(testv1.Withdrawn_builder{Amount: s.A.Balance}.AccountEvent()), urdr.Events(testv1.Deposited_builder{Amount: s.A.Balance}.AccountEvent()), nil
				})
			res, err := c.Execute(t.Context(), transferReq("a", "b", 0))
			if err != nil || res.State.A.Balance != 0 || res.State.B.Balance != 30 {
				t.Errorf("the command says %v, %v, want 0 and 30", res.State, err)
			}
			r.wantBalance(t, "a", 0)
			r.wantBalance(t, "b", 30)
		},
		"rejection": func(t *testing.T, r *restore, m *meanwhile) {
			c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId,
				func(a Account, _ context.Context, _ *testv1.GetAccountRequest) ([]*testv1.AccountEvent, error) {
					m.once()
					if a.Balance < 30 {
						return nil, connect.NewError(connect.CodeFailedPrecondition, "the balance is too low")
					}
					return urdr.Events(testv1.Deposited_builder{Amount: 30}.AccountEvent()), nil
				}, identified)
			for range 2 {
				res, err := c.Execute(t.Context(), getReq("a"))
				if err != nil || res.State.Balance != 60 {
					t.Errorf("the command says %d, %v, want 60", res.State.Balance, err)
				}
			}
			r.wantBalance(t, "a", 60)
		},
		// The caller took the version from the former events.
		"expected version": func(t *testing.T, r *restore, m *meanwhile) {
			c := urdr.NewCommand(r.accounts, (*testv1.GetAccountRequest).GetAccountId, double(m),
				urdr.WithExpectedVersion(func(*testv1.GetAccountRequest) uint64 { return 2 }))
			_, err := c.Execute(t.Context(), getReq("a"))
			wantCode(t, err, connect.CodeAborted)
			r.wantBalance(t, "a", 30)
		},
	} {
		t.Run(name, func(t *testing.T) {
			onRestore(t, func(t *testing.T, r *restore) {
				m := new(meanwhile)
				m.run = func() { r.notice(t) }
				test(t, r, m)
				if m.runs.Load() < 1 {
					t.Error("nothing was decided")
				}
			})
		})
	}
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
				if err := read(t.Context(), r); err != nil {
					t.Fatal(err)
				}
				if once.runs.Load() == 0 {
					t.Fatal("nothing was read")
				}
				r.wantBalance(t, "a", map[string]int64{"command": 60, "query": 30}[name])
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
		// restore brings the backup back, which another command finds out.
		restore func()
		ended   chan error
	}
	// The error of a command that ran in a handler ends the test.
	handle := func(w *work, send func() error) error {
		w.restore()
		err := send()
		select {
		case w.ended <- err:
		default:
		}
		return err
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
		"reactor": func(t *testing.T, w *work) {
			urdr.React(urdr.NewReactor(w.app, "book"), w.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
				return handle(w, func() error { return w.deposit.SendAccepted(ctx, r, depositReq("booked", 1)) })
			})
		},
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
			restored := cluster.Handler(after)
			var current atomic.Pointer[http.Handler]
			current.Store(&before)
			w := &work{ended: make(chan error, 1)}
			srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				h := current.Load()
				(*h).ServeHTTP(rw, r)
				// The scheduler writes down how a command went.
				if name == "schedule" && h == &restored && strings.HasSuffix(r.URL.Path, "/ApplyState") {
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
			w.restore = sync.OnceFunc(func() {
				current.Store(&restored)
				if _, err := w.deposit.Execute(context.WithoutCancel(t.Context()), depositReq("other", 1)); err != nil {
					t.Error(err)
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
