package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// ledgerRelease is one process of a release with some generations of the ledger
// View, and an Action that sends a notice of every deposit that the public one
// has.
type ledgerRelease struct {
	*trackedProcess
	views   map[string]*urdr.TrackedView[pgx.Tx]
	notices *urdr.Action
	sent    *notices
}

// notices counts the sends by effect key, as their destination would.
type notices struct {
	mu   sync.Mutex
	keys map[string]int
}

func (n *notices) send(key string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.keys[key]++
}

func (n *notices) all() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Sorted(maps.Keys(n.keys))
}

func releaseOn(t *testing.T, b *books, db urdr.ViewStore[pgx.Tx], cell urdr.Cell, sent *notices, generations ...string) *ledgerRelease {
	t.Helper()
	f := newFixtureFor(nil, func() urdr.Cell { return cell })
	r := &ledgerRelease{trackedProcess: &trackedProcess{fixture: f, books: b}, views: map[string]*urdr.TrackedView[pgx.Tx]{}, sent: sent}
	// The registration of the Action waits for the View, whatever the order.
	r.notices = urdr.NewAction(f.app, "notices")
	var all []*urdr.TrackedView[pgx.Tx]
	for _, g := range generations {
		view := urdr.NewTrackedView(f.app, "ledger", g, db)
		urdr.ProjectBatch(view, f.accounts, applyTo(g), movements()...)
		r.views[g] = view
		all = append(all, view)
	}
	r.view = all[0]
	r.query = urdr.AppliedQuery(all[0], (*testv1.ListLedgerRequest).GetAfter, readFrom(generations[0]), func() (more []urdr.AppliedOption[pgx.Tx, *testv1.ListLedgerRequest, *testv1.ListLedgerResponse]) {
		for i, view := range all[1:] {
			more = append(more, urdr.WithGeneration(view, readFrom(generations[i+1])))
		}
		return more
	}()...)
	urdr.On(r.notices, f.accounts, (*testv1.AccountEvent).GetDeposited, "deposit-notice", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		var there bool
		if err := b.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM urdr_views v JOIN urdr_view_results r ON r.view = v.view AND r.generation_id = v.public_id
			WHERE v.view = 'ledger' AND r.position = $1 AND r.result = 'applied')`, a.Position()).Scan(&there); err != nil {
			return err
		}
		if !there {
			t.Errorf("the notice of %s ran before the public ledger had it", a.Position())
		}
		sent.send(a.Effect("notice"))
		return nil
	}, urdr.WithPublicView(all[0], all[1:]...))
	return r
}

func (r *ledgerRelease) wantSent(t *testing.T, n int) {
	t.Helper()
	if got := r.sent.all(); len(got) != n {
		t.Errorf("%d notices were sent, want %d", len(got), n)
	}
}

func (r *ledgerRelease) awaitNotice(t *testing.T, token string) {
	t.Helper()
	if err := r.notices.Await(awaitCtx(t), token); err != nil {
		t.Fatal(err)
	}
}

// sameTotals compares the tables of the two generations.
func sameTotals(ctx context.Context, tx pgx.Tx) error {
	var differ int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM ledger_v1 a FULL JOIN ledger_v2 b USING (account) WHERE a.total IS DISTINCT FROM b.total`).Scan(&differ); err != nil {
		return err
	}
	if differ != 0 {
		return fmt.Errorf("%d accounts differ", differ)
	}
	return nil
}

func (r *ledgerRelease) begin(t *testing.T, id, to string) ops.ViewSwitch[pgx.Tx] {
	t.Helper()
	op, err := ops.BeginSwitch(awaitCtx(t), r.views[to], id)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

// serving returns the generation of the Cell and the one of the application's
// database.
func (r *ledgerRelease) serving(t *testing.T) (cell, database string) {
	t.Helper()
	out, err := r.cell.ReadView(t.Context(), urdrv1.ReadViewRequest_builder{View: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.books.pool.QueryRow(t.Context(), `SELECT coalesce((SELECT generation FROM urdr_views v JOIN urdr_view_generations g ON g.id = v.public_id WHERE v.view = 'ledger'), '')`).Scan(&database); err != nil {
		t.Fatal(err)
	}
	return strings.TrimPrefix(out.GetState().GetServing(), "ledger@"), database
}

func (r *ledgerRelease) wantServing(t *testing.T, want string) {
	t.Helper()
	if cell, database := r.serving(t); cell != want || database != want {
		t.Errorf("the Cell serves %q and the database %q, want %q", cell, database, want)
	}
}

func newLedger(t *testing.T, cell urdr.Cell, generations ...string) *ledgerRelease {
	t.Helper()
	b := newBooks(t)
	r := releaseOn(t, b, b, cell, &notices{keys: map[string]int{}}, generations...)
	r.migrated(t)
	return r
}

func TestAViewSwitchesWhileItsStreamsGoOn(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := urdr.WithActor(awaitCtx(t), "user:42")
		r := newLedger(t, cell, "v1", "v2")
		run(t, r.app)
		var writers sync.WaitGroup
		stop := make(chan struct{})
		var deposits atomic.Int64
		compared := 0
		last := make([]string, 3)
		for w := range last {
			writers.Go(func() {
				id := fmt.Sprint(w)
				for {
					select {
					case <-stop:
						return
					default:
					}
					switch out, err := r.deposit.Execute(ctx, depositReq(id, 2)); {
					case err == nil:
						deposits.Add(1)
						last[w] = out.Token
						// This event does not wait for the View, so it stays open.
						if _, err := r.withdraw.Execute(ctx, testv1.WithdrawRequest_builder{AccountId: id, Amount: 1}.Build()); err != nil {
							t.Error("another event was held back:", err)
							return
						}
					case connect.CodeOf(err) == connect.CodeUnavailable:
						if _, err := r.withdraw.Execute(ctx, testv1.WithdrawRequest_builder{AccountId: id, Amount: 0}.Build()); err != nil {
							t.Error("another event was held back:", err)
							return
						}
					default:
						t.Error(err)
						return
					}
				}
			})
		}
		eventually(t, "every account has a notice", func() bool { return len(r.sent.all()) > 10 })
		for i, to := range []string{"v2", "v1", "v2"} { // There, back and there again.
			id := fmt.Sprint("switch-", i)
			op, err := ops.BeginSwitch(ctx, r.views[to], id)
			if err != nil {
				t.Fatal(err)
			}
			if err := op.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error {
				// Nothing new reaches the generations that are being compared.
				if _, err := r.deposit.Execute(ctx, depositReq("0", 2)); connect.CodeOf(err) != connect.CodeUnavailable {
					t.Error("a deposit during the comparison:", err)
				}
				compared++
				return sameTotals(ctx, tx)
			}); err != nil {
				t.Fatal(err)
			}
			if err := op.Complete(ctx, sameTotals); err != nil {
				t.Error("again:", err)
			}
			r.wantServing(t, to)
			// The ID stays the one of this operation, also when it is over.
			if err := r.begin(t, id, to).Complete(ctx, func(context.Context, pgx.Tx) error { return errors.New("compared again") }); err != nil {
				t.Error("the finished switch:", err)
			}
			wantCode(t, ops.AbortSwitch(ctx, r.views[to], id), connect.CodeFailedPrecondition)
			wantHistory(t, r.app, urdrv1.RequestKind_REQUEST_KIND_VIEW_SWITCH, id, "ledger", urdrv1.RunningOperation_STAGE_ACTIVATED,
				urdrv1.RunningOperation_STAGE_PREPARED, urdrv1.RunningOperation_STAGE_CUT, urdrv1.RunningOperation_STAGE_CLOSING)
		}
		close(stop)
		writers.Wait()
		if compared < 3 {
			t.Error("the generations were compared", compared, "times")
		}
		final := r.put(t, "0", 5)
		for _, token := range append(last, final) {
			r.awaitNotice(t, token)
		}
		r.wantSent(t, int(deposits.Load())+1)
		got, err := r.list(ctx, "0", final)
		if want := []int64{r.balance(t, "0")}; err != nil || !slices.Equal(got, want) {
			t.Errorf("the ledger is %v, %v; want %v", got, err, want)
		}
	})
}

func TestASwitchToAnotherResultIsAborted(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		r := newLedger(t, cell, "v1", "v2")
		run(t, r.app)
		r.awaitNotice(t, r.put(t, "1", 7))
		different := errors.New("the totals differ")
		op := r.begin(t, "first", "v2")
		if err := op.Complete(ctx, func(context.Context, pgx.Tx) error { return different }); !errors.Is(err, different) {
			t.Error("Complete =", err)
		}
		r.wantServing(t, "v1")
		for _, again := range []ops.ViewSwitch[pgx.Tx]{op, r.begin(t, "first", "v2")} {
			if err := again.Complete(ctx, sameTotals); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "aborted") {
				t.Error("the aborted switch:", err)
			}
		}
		if err := ops.AbortSwitch(ctx, r.views["v1"], "first"); err != nil {
			t.Error(err)
		}
		// Everything goes on, and another operation can follow.
		r.awaitNotice(t, r.put(t, "1", 5))
		r.wantSent(t, 2)
		if err := r.begin(t, "second", "v2").Complete(ctx, sameTotals); err != nil {
			t.Fatal(err)
		}
		r.wantServing(t, "v2")
	})
}

// failing is a Cell and an application's database that fail at one of the
// steps of an operation, before or after they do it.
type failing struct {
	urdr.Cell
	*books
	// at counts down to the step that fails.
	at   atomic.Int64
	fail func() error
}

func (f *failing) step(do func() error) error {
	if f.at.Add(-1) == 0 {
		return f.fail()
	}
	if err := do(); err != nil {
		return err
	}
	if f.at.Add(-1) == 0 {
		return f.fail() // The answer is lost.
	}
	return nil
}

func (f *failing) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	return f.step(func() error { return f.books.Transact(ctx, fn) })
}

func (f *failing) Snapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	return f.step(func() error { return f.books.Snapshot(ctx, fn) })
}

func (f *failing) BeginViewSwitch(ctx context.Context, r *urdrv1.BeginViewSwitchRequest) (out *urdrv1.BeginViewSwitchResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.BeginViewSwitch(ctx, r); return err })
}

func (f *failing) PrepareViewSwitch(ctx context.Context, r *urdrv1.PrepareViewSwitchRequest) (out *urdrv1.PrepareViewSwitchResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.PrepareViewSwitch(ctx, r); return err })
}

func (f *failing) ActivateViewSwitch(ctx context.Context, r *urdrv1.ActivateViewSwitchRequest) (out *urdrv1.ActivateViewSwitchResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.ActivateViewSwitch(ctx, r); return err })
}

func (f *failing) AbortViewSwitch(ctx context.Context, r *urdrv1.AbortViewSwitchRequest) (out *urdrv1.AbortViewSwitchResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.AbortViewSwitch(ctx, r); return err })
}

// Wherever a process stops, another one finds out how far the operation is, and
// can end it in either way. A step that only lost its answer is repeated.
func TestASwitchGoesOnAfterEveryInterruption(t *testing.T) {
	t.Parallel()
	for _, then := range []string{"complete", "abort", "retry"} {
		t.Run(then, func(t *testing.T) {
			t.Parallel()
			overBoth(t, func(t *testing.T, cell urdr.Cell) {
				r := newLedger(t, cell, "v1", "v2")
				run(t, r.app)
				serving, other := "v1", "v2"
				aborted, completed := 0, 0
				for at := int64(1); ; at++ {
					token := r.put(t, "1", 1)
					for _, view := range r.views {
						if err := view.Await(awaitCtx(t), token); err != nil {
							t.Fatal(err)
						}
					}
					ctx, crash := context.WithCancel(awaitCtx(t))
					f := &failing{Cell: cell, books: r.books, fail: func() error {
						if then == "retry" {
							return connect.NewError(connect.CodeUnavailable, "the answer was lost")
						}
						crash()
						return ctx.Err()
					}}
					f.at.Store(at)
					crashing := releaseOn(t, r.books, f, f, r.sent, serving, other)
					id := fmt.Sprint("switch-", at)
					op, err := ops.BeginSwitch(ctx, crashing.views[other], id)
					if err == nil {
						err = op.Complete(ctx, sameTotals)
					}
					done := f.at.Load() > 0 // Nothing failed any more.
					if done && err != nil || then == "retry" && op != nil && err != nil {
						t.Fatalf("step %d: %v", at, err)
					}
					crash()
					if then == "abort" {
						err := ops.AbortSwitch(awaitCtx(t), r.views[serving], id)
						if err == nil {
							aborted++
							r.wantServing(t, serving)
							continue
						}
						// It had not begun, or the new generation was public.
						if code := connect.CodeOf(err); code != connect.CodeFailedPrecondition && code != connect.CodeNotFound {
							t.Fatalf("step %d: %v", at, err)
						}
					}
					if err := r.begin(t, id, other).Complete(awaitCtx(t), sameTotals); err != nil {
						t.Fatalf("step %d: %v", at, err)
					}
					r.wantServing(t, other)
					serving, other = other, serving
					completed++
					if done {
						r.awaitNotice(t, r.put(t, "1", 1))
						r.wantSent(t, int(at)+1)
						if completed == 0 || (aborted > 0) != (then == "abort") {
							t.Errorf("%d operations were aborted and %d completed", aborted, completed)
						}
						return
					}
				}
			})
		})
	}
}

func TestWhatHappensDuringTheComparison(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		during func(t *testing.T, r *ledgerRelease)
		say    string
	}{
		"something is erased": {func(t *testing.T, r *ledgerRelease) {
			if err := r.books.Transact(t.Context(), func(tx pgx.Tx) error {
				a, err := r.books.Lock(t.Context(), tx, "ledger")
				if err != nil {
					return err
				}
				a.Erasures++
				if _, err := tx.Exec(t.Context(), `DELETE FROM ledger_v1`); err != nil {
					return err
				}
				return r.books.Save(t.Context(), tx, "ledger", a)
			}); err != nil {
				t.Error(err)
			}
		}, "erased"},
		"another process aborts": {func(t *testing.T, r *ledgerRelease) {
			if err := ops.AbortSwitch(t.Context(), r.views["v1"], "first"); err != nil {
				t.Error(err)
			}
		}, "aborted"},
		// The late process then belongs to an operation of the past.
		"another operation follows": {func(t *testing.T, r *ledgerRelease) {
			if err := ops.AbortSwitch(t.Context(), r.views["v1"], "first"); err != nil {
				t.Error(err)
			}
			if err := r.begin(t, "second", "v2").Complete(awaitCtx(t), sameTotals); err != nil {
				t.Error(err)
			}
			if err := r.begin(t, "third", "v1").Complete(awaitCtx(t), sameTotals); err != nil {
				t.Error(err)
			}
		}, "later"},
		// What the late process wanted is done, whatever came afterwards.
		"another process completes it": {func(t *testing.T, r *ledgerRelease) {
			if err := r.begin(t, "first", "v2").Complete(awaitCtx(t), sameTotals); err != nil {
				t.Error(err)
			}
			if err := r.begin(t, "second", "v1").Complete(awaitCtx(t), sameTotals); err != nil {
				t.Error(err)
			}
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			overBoth(t, func(t *testing.T, cell urdr.Cell) {
				r := newLedger(t, cell, "v1", "v2")
				run(t, r.app)
				r.awaitNotice(t, r.put(t, "1", 7))
				var once sync.Once
				err := r.begin(t, "first", "v2").Complete(awaitCtx(t), func(ctx context.Context, tx pgx.Tx) error {
					err := sameTotals(ctx, tx)
					once.Do(func() { tc.during(t, r) })
					return err
				})
				if tc.say == "" && err != nil || tc.say != "" && (connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), tc.say)) {
					t.Error("Complete =", err)
				}
				r.wantServing(t, "v1")
				r.awaitNotice(t, r.put(t, "1", 5))
				r.wantSent(t, 2)
			})
		})
	}
}

// While both generations are compared, nothing writes to them, also no worker
// that has lost its grant.
func TestAFrozenGenerationRefusesALateWorker(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	r := newLedger(t, open(), "v1", "v2")
	run(t, r.app)
	r.awaitNotice(t, r.put(t, "1", 7))
	claim := func(name, position string) error {
		return r.books.Transact(t.Context(), func(tx pgx.Tx) error {
			var g urdr.ViewGeneration
			if err := tx.QueryRow(t.Context(), `SELECT view, generation, id, source, epoch, contract FROM urdr_view_generations WHERE generation = $1`, name).
				Scan(&g.View, &g.Name, &g.ID, &g.Source, &g.Epoch, &g.Contract); err != nil {
				return err
			}
			_, err := r.books.Claim(t.Context(), tx, g, []string{position})
			return err
		})
	}
	if err := r.begin(t, "first", "v2").Complete(awaitCtx(t), func(ctx context.Context, tx pgx.Tx) error {
		for _, g := range []string{"v1", "v2"} {
			if err := claim(g, "late"); err == nil {
				t.Errorf("a late worker wrote to %s during the comparison", g)
			}
		}
		return sameTotals(ctx, tx)
	}); err != nil {
		t.Fatal(err)
	}
	if err := ops.Retire(t.Context(), r.views["v2"], "v2"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Error("the public generation was retired:", err)
	}
	if err := ops.Retire(t.Context(), r.views["v2"], "v01"); connect.CodeOf(err) != connect.CodeNotFound {
		t.Error("a generation that never was is retired:", err)
	}
	for range 2 {
		if err := ops.Retire(t.Context(), r.views["v2"], "v1"); err != nil {
			t.Fatal(err)
		}
	}
	if err := claim("v1", "late"); err == nil {
		t.Error("a late worker wrote to a retired generation")
	}
	if _, err := ops.BeginSwitch(t.Context(), r.views["v1"], "back"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Error("a retired generation came back:", err)
	}
	// The next release goes on without it.
	next := releaseOn(t, r.books, r.books, r.cell, r.sent, "v2")
	next.migrated(t)
	r.awaitNotice(t, next.put(t, "1", 5))
	next.wantSent(t, 2)
}

// timingOut is an application's database whose connections time out for a while.
type timingOut struct {
	*books
	left atomic.Int64
}

func (s *timingOut) fails() error {
	if s.left.Add(-1) >= 0 {
		return fmt.Errorf("connect: %w", context.DeadlineExceeded)
	}
	return nil
}

func (s *timingOut) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	if err := s.fails(); err != nil {
		return err
	}
	return s.books.Transact(ctx, fn)
}

func (s *timingOut) Snapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	if err := s.fails(); err != nil {
		return err
	}
	return s.books.Snapshot(ctx, fn)
}

// A timeout of the application's database is not the end of the caller's.
func TestASwitchOutlastsTheTimeoutsOfTheDatabase(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	r := newLedger(t, open(), "v1", "v2")
	run(t, r.app)
	r.awaitNotice(t, r.put(t, "1", 7))
	db := &timingOut{books: r.books}
	op := releaseOn(t, r.books, db, r.cell, r.sent, "v1", "v2").begin(t, "first", "v2")
	db.left.Store(3)
	if err := op.Complete(awaitCtx(t), func(ctx context.Context, tx pgx.Tx) error {
		return sameTotals(ctx, tx)
	}); err != nil {
		t.Fatal(err)
	}
	r.wantServing(t, "v2")
}

// An Action goes on with the public generation although the process also names
// one that it cannot use, in any order.
func TestARefusedGenerationHoldsNobodyUp(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell := open()
	r := newLedger(t, cell, "v1", "v2")
	stop := run(t, r.app)
	r.awaitNotice(t, r.put(t, "1", 7))
	if err := r.begin(t, "first", "v2").Complete(awaitCtx(t), sameTotals); err != nil {
		t.Fatal(err)
	}
	stop()
	r.books.exec(t, `UPDATE urdr_view_generations SET contract = 'other' WHERE generation = 'v1'`)
	next := releaseOn(t, r.books, r.books, cell, r.sent, "v1", "v2")
	applied := urdr.NewAction(next.app, "applied")
	urdr.On(applied, next.accounts, (*testv1.AccountEvent).GetDeposited, "applied",
		func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, urdr.WithAppliedView(next.views["v1"], next.views["v2"]))
	run(t, next.app)
	token := next.put(t, "1", 5)
	next.awaitNotice(t, token)
	if err := applied.Await(awaitCtx(t), token); err != nil {
		t.Fatal(err)
	}
}

// Only the context ends a switch that waits. Another call goes on with it.
func TestASwitchSaysWhatItWaitsFor(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	r := newLedger(t, open(), "v1", "v2")
	run(t, r.app)
	r.awaitNotice(t, r.put(t, "1", 7))
	if err := ops.Pause(t.Context(), r.notices); err != nil {
		t.Fatal(err)
	}
	token := r.put(t, "1", 5)
	for _, view := range r.views {
		if err := view.Await(awaitCtx(t), token); err != nil {
			t.Fatal(err)
		}
	}
	op := r.begin(t, "first", "v2")
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- op.Complete(ctx, sameTotals) }()
	eventually(t, "the switch waits for the Action", func() bool {
		_, err := r.cell.PrepareViewSwitch(t.Context(), urdrv1.PrepareViewSwitchRequest_builder{Stage: urdrv1.EmissionStage_builder{
			SourceEpoch: r.cell.PositionInfo().GetEpoch(), OperationId: "first", Number: 1}.Build()}.Build())
		return err != nil && strings.Contains(err.Error(), "notices")
	})
	cancel()
	if err := <-stopped; !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	r.wantServing(t, "v1")
	if err := ops.Resume(t.Context(), r.notices); err != nil {
		t.Fatal(err)
	}
	if err := op.Complete(awaitCtx(t), sameTotals); err != nil {
		t.Fatal(err)
	}
	r.wantServing(t, "v2")
	r.wantSent(t, 2)
}

// A lost ledger is built again from the log, while the notices that need it wait
// under their old effect keys.
func TestARebuildReplacesALostLedger(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		old := newLedger(t, cell, "v1")
		stop := run(t, old.app)
		token := old.put(t, "1", 7)
		old.awaitNotice(t, token)
		stop()
		waits := old.put(t, "1", 5)
		old.books.exec(t, `TRUNCATE urdr_views, urdr_view_generations, urdr_view_results, ledger_v1`)

		next := releaseOn(t, old.books, old.books, cell, old.sent, "v2")
		next.migrated(t)
		run(t, next.app)
		if err := next.view.Await(awaitCtx(t), waits); err != nil {
			t.Fatal(err)
		}
		// The new generation is complete, but nobody has said that it is right.
		next.wantNotPublic(t, waits)
		next.wantSent(t, 1)
		if _, err := ops.BeginSwitch(ctx, next.view, "switch"); err != nil {
			t.Fatal(err)
		}
		// An ordinary switch would wait for the lost tables for ever.
		short, cancel := context.WithCancel(ctx)
		cancel()
		op, err := ops.BeginSwitch(ctx, next.view, "switch")
		if err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(short, sameTotals); !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		if err := ops.AbortSwitch(ctx, next.view, "switch"); err != nil {
			t.Fatal(err)
		}
		rebuild, err := ops.BeginRebuild(ctx, next.view, "rebuild")
		if err != nil {
			t.Fatal(err)
		}
		if err := rebuild.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error {
			got, err := readFrom("v2")(ctx, tx, testv1.ListLedgerRequest_builder{AccountId: "1"}.Build())
			if err == nil && !slices.Equal(got.GetAmounts(), []int64{12}) {
				err = fmt.Errorf("the rebuilt ledger has %v", got)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		next.wantServing(t, "v2")
		next.awaitNotice(t, waits)
		next.wantSent(t, 2)
		next.wantList(t, "1", waits, 12)
		if err := releaseOn(t, old.books, old.books, cell, old.sent, "v1").app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Error("the lost generation registered again:", err)
		}
	})
}

// A new version of an upcaster cuts the old generation off from its events. The
// notices that it can no longer confirm go on after a rebuild.
func TestARebuildFollowsAnUpcaster(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		old := newLedger(t, cell, "v1")
		stop := run(t, old.app)
		old.awaitNotice(t, old.put(t, "1", 7))
		stop()

		next := releaseOn(t, old.books, old.books, cell, old.sent, "v2")
		next.accounts.Upcast("same", func(e *testv1.AccountEvent) *testv1.AccountEvent { return e }, urdr.WithSameCases)
		next.migrated(t)
		change, err := ops.BeginEmissionChange(ctx, next.app, "upcaster")
		if err != nil {
			t.Fatal(err)
		}
		if err := change.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		run(t, next.app)
		waits := next.put(t, "1", 5)
		op, err := ops.BeginSwitch(ctx, next.view, "switch")
		if err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx, sameTotals); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "rebuild") {
			t.Error("a switch from a generation that gets no events:", err)
		}
		next.wantServing(t, "v1")
		if op, err = ops.BeginRebuild(ctx, next.view, "rebuild"); err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx, func(context.Context, pgx.Tx) error { return nil }); err != nil {
			t.Fatal(err)
		}
		next.wantServing(t, "v2")
		next.awaitNotice(t, waits)
		next.wantSent(t, 2)
		next.wantList(t, "1", waits, 12)
	})
}

// After a restore of the Cell the View keeps its name. The generation of before
// is void, and what the database knows about later operations does not matter.
func TestARebuildFollowsARestore(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		ctx := awaitCtx(t)
		old := newLedger(t, cell, "v1", "v2")
		stop := run(t, old.app)
		old.awaitNotice(t, old.put(t, "1", 7))
		if err := old.begin(t, "before", "v2").Complete(ctx, sameTotals); err != nil {
			t.Fatal(err)
		}
		frozen := old.begin(t, "frozen", "v1") // The restore interrupts it.
		stop()
		old.books.exec(t, `ALTER TABLE ledger_v1 RENAME TO before; CREATE TABLE ledger_v3 (account text PRIMARY KEY, total bigint NOT NULL)`)

		restored := restore()
		wantBefore(t, "the interrupted switch", frozen.Complete(ctx, sameTotals))
		next := releaseOn(t, old.books, old.books, restored, old.sent, "v3")
		next.migrated(t)
		if _, err := ops.BeginRebuild(ctx, next.view, "rebuild"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Error("two operations at once:", err)
		}
		if err := ops.AbortSwitch(ctx, next.view, "frozen"); err != nil {
			t.Fatal(err)
		}
		for _, paused := range []ops.Group{next.view, next.notices} {
			if err := ops.Resume(ctx, paused); err != nil {
				t.Fatal(err)
			}
		}
		run(t, next.app)
		token := next.put(t, "1", 5)
		op, err := ops.BeginRebuild(ctx, next.view, "rebuild")
		if err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error { return nil }); err != nil {
			t.Fatal(err)
		}
		next.wantServing(t, "v3")
		next.awaitNotice(t, token)
		next.wantSent(t, 2)
		next.wantList(t, "1", token, 12)
	})
}

// A Cell can be restored to before the View started. The database then still
// names a generation that is void, which must not hide the first one that
// starts. The generation of another Cell is not void.
func TestTheFirstGenerationAfterARestoreIsPublic(t *testing.T) {
	t.Parallel()
	for name, void := range map[string]bool{"this Cell": true, "another Cell": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, open := testStore(t)
			cell := open()
			if err := cell.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			source := cell.PositionInfo().GetSource()
			if !void {
				source = "another"
			}
			b := newBooks(t)
			b.exec(t, `INSERT INTO urdr_views (view, public_id) VALUES ('ledger', 'void')`)
			b.exec(t, `INSERT INTO urdr_view_generations VALUES ('ledger', 'v1', 'void', $1, 'before', 'contract')`, source)
			p := process(b, cell, "v2", nil).migrated(t)
			urdrtest.Run(t, p.app)
			token := p.put(t, "1", 7)
			if void {
				p.wantList(t, "1", token, 7)
			} else {
				p.wantNotPublic(t, token)
			}
		})
	}
}
