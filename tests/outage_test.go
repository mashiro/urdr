package urdr_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/urdrtest"
)

// errLost is the database failing for a while: a lost connection.
var errLost = errors.New("connection reset by peer")

// faultyStore fails the operations it is told to, each the number of
// times it is told to.
type faultyStore struct {
	store.Store
	mu     sync.Mutex
	faults map[string]int
	// bare has Reject refuse a taken command id without the outcome
	// recorded under it, as a store that has none at hand does.
	bare atomic.Bool
}

// The operations a faultyStore fails.
const (
	// Reading a command id's outcome.
	faultOutcome = "outcome"
	// Appending, before anything is stored.
	faultAppend = "append"
	// Appending: the transaction commits, and then its result is lost.
	faultAck = "ack"
	// Recording a rejection.
	faultReject = "reject"
)

func (s *faultyStore) failNext(op string, times int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.faults == nil {
		s.faults = map[string]int{}
	}
	s.faults[op] += times
}

func (s *faultyStore) fails(op string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.faults[op] == 0 {
		return false
	}
	s.faults[op]--
	return true
}

func (s *faultyStore) Outcome(ctx context.Context, key string, retention time.Duration) (store.Outcome, bool, error) {
	if s.fails(faultOutcome) {
		return store.Outcome{}, false, errLost
	}
	return s.Store.Outcome(ctx, key, retention)
}

func (s *faultyStore) Append(ctx context.Context, a store.Append, inline func(context.Context, store.Tx, []store.Record) error) ([]store.Record, error) {
	if s.fails(faultAppend) {
		return nil, errLost
	}
	records, err := s.Store.Append(ctx, a, inline)
	if err == nil && s.fails(faultAck) {
		return nil, errLost
	}
	return records, err
}

func (s *faultyStore) Reject(ctx context.Context, o store.Outcome, at []store.StreamVersion, retention time.Duration) error {
	if s.fails(faultReject) {
		return errLost
	}
	err := s.Store.Reject(ctx, o, at, retention)
	if s.bare.Load() && errors.Is(err, store.ErrDuplicateCommand) {
		return store.ErrDuplicateCommand
	}
	return err
}

// newFaultyFixture is newFixture on a faultyStore.
func newFaultyFixture(t *testing.T) (*fixture, *faultyStore) {
	t.Helper()
	f := newFixture(t)
	fs := &faultyStore{Store: f.another()}
	app := urdr.New(fs)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	f.app, f.accounts = app, accounts
	f.deposit = urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId))
	f.withdraw = urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw,
		urdr.WithCommandID((*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId))
	f.migrate(t)
	return f, fs
}

// The database failing while a command runs is not the command's
// decision: the client gets an error that is not one (Internal), nothing
// is recorded under the command's id, and sent again with the id once the
// database is back, the command runs once, or, if it had committed, is
// replayed.
func TestADatabaseFailureIsNotRecordedAsTheCommandsOutcome(t *testing.T) {
	t.Parallel()
	for _, fault := range []string{faultAppend, faultAck} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f, fs := newFaultyFixture(t)
			req := withID(depositReq("1", 5), "k")

			fs.failNext(fault, 1)
			_, err := f.deposit.Execute(ctx, req)
			wantCode(t, err, connect.CodeInternal)
			if fault == faultAppend {
				if got := countEvents(t, f.db); got != 0 {
					t.Fatalf("events = %d after the failure, want none", got)
				}
				var n int
				if err := f.db.QueryRow(ctx, `SELECT count(*) FROM urdr_commands`).Scan(&n); err != nil || n != 0 {
					t.Fatalf("outcomes = %d, %v; want none recorded", n, err)
				}
			}
			for range 2 {
				res, err := f.deposit.Execute(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				if res.Version != 1 || res.State.Balance != 5 {
					t.Errorf("result = version %d, balance %d; want 1, 5", res.Version, res.State.Balance)
				}
			}
			if countEvents(t, f.db) != 1 || f.balance(t, "1") != 5 {
				t.Errorf("events, balance = %d, %d; want the deposit once", countEvents(t, f.db), f.balance(t, "1"))
			}
		})
	}
}

// A rejected command sent again reads the outcome recorded under its id,
// and the database failing then is not a decision either: the client gets
// Internal, and the first rejection the next time.
func TestAFailedReadOfARecordedRejectionIsNotADecision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, fs := newFaultyFixture(t)
	req := withID(withdrawReq("1", 100), "w")
	_, err := f.withdraw.Execute(ctx, req)
	wantCode(t, err, connect.CodeFailedPrecondition)

	// On a store that refuses a taken id without the outcome recorded
	// under it.
	fs.bare.Store(true)
	fs.failNext(faultOutcome, 1)
	_, err = f.withdraw.Execute(ctx, req)
	wantCode(t, err, connect.CodeInternal)
	_, err = f.withdraw.Execute(ctx, req)
	wantCode(t, err, connect.CodeFailedPrecondition)
}

// A rejection that could not be recorded, the database failing, is not
// returned as one: the client gets Internal, and the command sent again
// is decided again, on the state then.
func TestARejectionNotRecordedIsDecidedAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, fs := newFaultyFixture(t)
	req := withID(withdrawReq("1", 100), "w")

	fs.failNext(faultReject, 1)
	_, err := f.withdraw.Execute(ctx, req)
	wantCode(t, err, connect.CodeInternal)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 150)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		res, err := f.withdraw.Execute(ctx, req)
		if err != nil {
			t.Fatalf("the withdrawal sent again: %v, want it decided on the balance now", err)
		}
		if res.State.Balance != 50 {
			t.Errorf("balance = %d, want 50", res.State.Balance)
		}
	}
	if got := f.balance(t, "1"); got != 50 {
		t.Errorf("balance = %d, want one withdrawal", got)
	}
}

// What the application's Load or handler returns as Unavailable, or as an
// error that is not a *connect.Error, is not recorded under the command's
// id either; a *connect.Error with a decision's code is.
func TestAnOutageInApplicationCodeIsNotRecorded(t *testing.T) {
	accountApps(t, testAnOutageInApplicationCodeIsNotRecorded)
}

func testAnOutageInApplicationCodeIsNotRecorded(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		load     error
		decide   error
		wantCode connect.Code
	}{
		{"load error", errors.New("the rates service is down"), nil, connect.CodeUnavailable},
		{"load Unavailable", outage, nil, connect.CodeUnavailable},
		{"handler error", nil, errors.New("the price list is unreadable"), connect.CodeInternal},
		{"handler Unavailable", nil, outage, connect.CodeUnavailable},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newFixture(t)
			var mu sync.Mutex
			failing := true
			deposit := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
				func(context.Context, *testv1.LimitedDepositRequest) (limit, error) {
					mu.Lock()
					defer mu.Unlock()
					if failing && c.load != nil {
						return limit{}, c.load
					}
					return limit{Max: 100}, nil
				},
				func(a Account, ctx context.Context, cmd *testv1.LimitedDepositRequest, in limit) ([]*testv1.AccountEvent, error) {
					mu.Lock()
					defer mu.Unlock()
					if failing && c.decide != nil {
						return nil, c.decide
					}
					return depositUpTo(a, ctx, cmd, in)
				}, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
			f.migrate(t)
			req := withID(limitedReq("1", 5), "k")

			_, err := deposit.Execute(ctx, req)
			wantCode(t, err, c.wantCode)
			mu.Lock()
			failing = false
			mu.Unlock()
			res, err := deposit.Execute(ctx, req)
			if err != nil {
				t.Fatalf("sent again: %v, want it run", err)
			}
			if res.Version != 1 || f.balance(t, "1") != 5 {
				t.Errorf("version, balance = %d, %d; want the deposit once", res.Version, f.balance(t, "1"))
			}
		})
	}
}

// A scheduled command, or one a reaction sends, that meets an outage is
// tried again until it runs, once.
func TestAnOutageInBackgroundCommandsIsRetried(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	var mu sync.Mutex
	loads := map[string]int{}
	deposit := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(_ context.Context, cmd *testv1.LimitedDepositRequest) (limit, error) {
			mu.Lock()
			defer mu.Unlock()
			if loads[cmd.GetAccountId()]++; loads[cmd.GetAccountId()] == 1 {
				return limit{}, outage
			}
			return limit{Max: 100}, nil
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	urdr.React(urdr.NewReactor(f.app, "copier"), f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.ID != "source" {
			return nil
		}
		_, rejected, err := deposit.Send(ctx, r, limitedReq("sent", 3))
		if rejected != nil {
			return urdr.Skip(rejected)
		}
		return err
	})
	f.migrate(t)
	urdrtest.Run(t, f.app)

	if err := deposit.ScheduleAt(ctx, "later", time.Now(), limitedReq("scheduled", 4)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("source", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "both commands run", func() bool { return f.balance(t, "scheduled") == 4 && f.balance(t, "sent") == 3 })
	urdrtest.Settle(t, f.app)
	if got := scheduled(t, f); got != 0 {
		t.Errorf("scheduled = %d, want the command cleared", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if loads["scheduled"] != 2 || loads["sent"] != 2 {
		t.Errorf("loads = %v, want each command tried twice", loads)
	}
}

// gatedStore lets a test hold or cut the connection after the append has
// been confirmed inside the transaction, before commit.
type gatedStore struct {
	store.Store
	gate func(store.Tx)
}

func (s gatedStore) Append(ctx context.Context, a store.Append, inline func(context.Context, store.Tx, []store.Record) error) ([]store.Record, error) {
	return s.Store.Append(ctx, a, func(ctx context.Context, tx store.Tx, records []store.Record) error {
		if len(records) > 0 && records[0].Seq == 0 {
			return store.ErrUnconfirmed
		}
		s.gate(tx)
		if inline != nil {
			return inline(ctx, tx, records)
		}
		return nil
	})
}

// The database itself failing: the connection running a command's
// transaction is cut. It is not recorded, and the command runs once when
// sent again.
func TestARealDatabaseFailureLeavesTheCommandToRunAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, another := testStore(t)
	reached := make(chan struct{})
	release := make(chan struct{})
	var cutOnce sync.Once
	var cutConn func()
	gate := func(tx store.Tx) {
		cutOnce.Do(func() {
			netConn := postgres.Tx(tx).Conn().PgConn().Conn()
			cutConn = func() { _ = netConn.Close() }
			close(reached)
			<-release
		})
	}
	f := newFixtureFor(db, func() store.Store { return gatedStore{another(), gate} })
	f.migrate(t)
	req := withID(depositReq("1", 5), "k")

	errc := make(chan error, 1)
	go func() {
		_, err := f.deposit.Execute(ctx, req)
		errc <- err
	}()
	<-reached
	// Cut the connection running the command's transaction.
	cutConn()
	close(release)
	if err := <-errc; err == nil || connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("the command with its connection cut: %v, want Internal", err)
	}
	if got := countEvents(t, f.db); got != 0 {
		t.Fatalf("events = %d, want none stored", got)
	}
	for range 2 {
		if _, err := f.deposit.Execute(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if countEvents(t, f.db) != 1 || f.balance(t, "1") != 5 {
		t.Errorf("events, balance = %d, %d; want the deposit once", countEvents(t, f.db), f.balance(t, "1"))
	}
}
