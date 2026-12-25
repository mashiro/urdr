package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
)

// eraseFrom removes an account from the table of a generation.
func eraseFrom(ctx context.Context, tx pgx.Tx, generation, account string) error {
	_, err := tx.Exec(ctx, `DELETE FROM ledger_`+generation+` WHERE account = $1`, account)
	return err
}

// withErasure lets the ledger of a release erase an account.
func (r *ledgerRelease) withErasure(erase func(context.Context, pgx.Tx, string, string) error, opts ...urdr.EraseOption) *ledgerRelease {
	urdr.OnErase(r.view, r.accounts, erase, opts...)
	return r
}

func erasable(t *testing.T, cell urdr.Cell, generations ...string) *ledgerRelease {
	t.Helper()
	b := newBooks(t)
	b.exec(t, `CREATE TABLE ledger_v3 (account text PRIMARY KEY, total bigint NOT NULL)`)
	return releaseOn(t, b, b, cell, &notices{keys: map[string]int{}}, generations...).withErasure(eraseFrom)
}

func (r *ledgerRelease) erase(t *testing.T, operation, account string) ops.Erasure {
	t.Helper()
	op, err := ops.BeginErasure(awaitCtx(t), r.accounts, account, operation)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

// passed waits until everything has handled the command.
func (r *ledgerRelease) passed(t *testing.T, token string) {
	t.Helper()
	for _, view := range r.views {
		if err := view.Await(awaitCtx(t), token); err != nil {
			t.Fatal(err)
		}
	}
	r.awaitNotice(t, token)
}

func (r *ledgerRelease) wantTotals(t *testing.T, account string, want int64, generations ...string) {
	t.Helper()
	for _, g := range generations {
		if got := r.books.total(t, g, account); got != want {
			t.Errorf("ledger_%s has %d for the account %s, want %d", g, got, account, want)
		}
	}
}

func (r *ledgerRelease) running(t *testing.T) (ids []string) {
	t.Helper()
	all, err := ops.ListErasures(t.Context(), r.app)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range all {
		ids = append(ids, op.OperationID())
	}
	return ids
}

func TestAnErasureReachesEveryGeneration(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		r := erasable(t, cell, "v1", "v2").migratedRelease(t)
		run(t, r.app)
		gone, kept := r.put(t, "1", 7), r.put(t, "2", 5)
		r.passed(t, gone)
		r.passed(t, kept)
		var position string
		if err := r.books.pool.QueryRow(ctx, `SELECT min(position) FROM urdr_view_results`).Scan(&position); err != nil {
			t.Fatal(err)
		}

		op := r.erase(t, "forget-1", "1")
		if op.OperationID() != "forget-1" || op.StreamID() != "1" || op.Decided() || !slices.Equal(r.running(t), []string{"forget-1"}) {
			t.Errorf("the operation is %q of %q, decided %t; running are %q", op.OperationID(), op.StreamID(), op.Decided(), r.running(t))
		}
		_, err := r.deposit.Execute(ctx, depositReq("1", 1))
		wantCode(t, err, connect.CodeUnavailable)
		r.passed(t, r.put(t, "2", 1))
		// Nothing gets around the operation.
		wantCode(t, r.accounts.Delete(ctx, "1", urdr.WithIgnoredSubscribers("ledger@v1", "ledger@v2", "notices")), connect.CodeFailedPrecondition)
		if _, err := ops.BeginSwitch(ctx, r.views["v2"], "beside"); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Error("a switch beside the erasure:", err)
		}
		if s, err := r.view.Applied(ctx, gone); s != urdr.AppliedAll || err != nil {
			t.Error("reads do not go on:", s, err)
		}

		if err := op.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx); err != nil {
			t.Error("again:", err)
		}
		wantCode(t, op.Abort(ctx), connect.CodeFailedPrecondition)
		r.wantTotals(t, "1", 0, "v1", "v2")
		r.wantTotals(t, "2", 6, "v1", "v2")
		if len(r.running(t)) != 0 {
			t.Error("still running:", r.running(t))
		}
		if s, err := r.view.Applied(ctx, gone); s != urdr.AppliedDeleted || err != nil {
			t.Error("the erased command:", s, err)
		}
		r.wantList(t, "2", kept, 6)
		_, err = r.deposit.Execute(ctx, depositReq("1", 1))
		wantCode(t, err, connect.CodeFailedPrecondition)

		// A worker that lost its grant long ago comes back.
		for _, g := range []string{"v1", "v2"} {
			if err := r.books.Transact(ctx, func(tx pgx.Tx) error {
				var stored urdr.ViewGeneration
				if err := tx.QueryRow(ctx, `SELECT view, generation, id, source, epoch, contract FROM urdr_view_generations WHERE generation = $1`, g).
					Scan(&stored.View, &stored.Name, &stored.ID, &stored.Source, &stored.Epoch, &stored.Contract); err != nil {
					return err
				}
				var erased []string
				rows, err := tx.Query(ctx, `SELECT position FROM urdr_view_results WHERE generation_id = $1 AND result = 'erased'`, stored.ID)
				if err != nil {
					return err
				}
				if erased, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
					return err
				}
				fresh, err := r.books.Claim(ctx, tx, stored, erased)
				// Opening the account is an event too, which the View does not take.
				if len(erased) == 0 || len(fresh) != 0 {
					t.Errorf("%s: %d events are erased, and %d of them would come back", g, len(erased), len(fresh))
				}
				return err
			}); err != nil {
				t.Error(err)
			}
		}
		// The ID stays the one of this operation.
		if again := r.erase(t, "forget-1", "1"); again.Complete(ctx) != nil {
			t.Error("the finished operation:", again.Complete(ctx))
		}
		_, err = ops.BeginErasure(ctx, r.accounts, "2", "forget-1")
		wantCode(t, err, connect.CodeFailedPrecondition)
		_, err = ops.FindErasure(ctx, r.app, "never")
		wantCode(t, err, connect.CodeNotFound)
		wantCode(t, r.accounts.Delete(ctx, "2"), connect.CodeFailedPrecondition)
		// The View goes on, and can switch.
		r.passed(t, r.put(t, "2", 1))
		if err := r.begin(t, "after", "v2").Complete(ctx, sameTotals); err != nil {
			t.Error(err)
		}
	})
}

func (r *ledgerRelease) migratedRelease(t *testing.T) *ledgerRelease {
	t.Helper()
	r.migrated(t)
	return r
}

// failingLedger loses an answer as failing does.
type failingLedger struct {
	recovery.ErasureLedger
	f *failing
}

func (l failingLedger) PrepareErasure(ctx context.Context, e recovery.Erasure) error {
	return l.f.step(func() error { return l.ErasureLedger.PrepareErasure(ctx, e) })
}

func (l failingLedger) FinishErasure(ctx context.Context, e recovery.Erasure, result recovery.ErasureResult) error {
	return l.f.step(func() error { return l.ErasureLedger.FinishErasure(ctx, e, result) })
}

func ends(t *testing.T, l recovery.ErasureLedger) map[string]recovery.ErasureResult {
	t.Helper()
	out := map[string]recovery.ErasureResult{}
	if err := l.VisitErasures(t.Context(), func(e recovery.Erasure, result recovery.ErasureResult) error {
		out[e.Operation] = result
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func (f *failing) BeginErasure(ctx context.Context, r *urdrv1.BeginErasureRequest) (out *urdrv1.BeginErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.BeginErasure(ctx, r); return err })
}

func (f *failing) ReadyErasure(ctx context.Context, r *urdrv1.ReadyErasureRequest) (out *urdrv1.ReadyErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.ReadyErasure(ctx, r); return err })
}

func (f *failing) DecideErasure(ctx context.Context, r *urdrv1.DecideErasureRequest) (out *urdrv1.DecideErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.DecideErasure(ctx, r); return err })
}

func (f *failing) ConfirmErasure(ctx context.Context, r *urdrv1.ConfirmErasureRequest) (out *urdrv1.ConfirmErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.ConfirmErasure(ctx, r); return err })
}

func (f *failing) FinishErasure(ctx context.Context, r *urdrv1.FinishErasureRequest) (out *urdrv1.FinishErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.FinishErasure(ctx, r); return err })
}

func (f *failing) AbortErasure(ctx context.Context, r *urdrv1.AbortErasureRequest) (out *urdrv1.AbortErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.AbortErasure(ctx, r); return err })
}

func (f *failing) ReleaseErasure(ctx context.Context, r *urdrv1.ReleaseErasureRequest) (out *urdrv1.ReleaseErasureResponse, err error) {
	return out, f.step(func() (err error) { out, err = f.Cell.ReleaseErasure(ctx, r); return err })
}

// Wherever a process stops, another one finds the operation and ends it: in
// either way before the decision, and only forward after it.
func TestAnErasureGoesOnAfterEveryInterruption(t *testing.T) {
	t.Parallel()
	for _, then := range []string{"complete", "abort", "retry"} {
		t.Run(then, func(t *testing.T) {
			t.Parallel()
			overBoth(t, func(t *testing.T, cell urdr.Cell) {
				ledger := recovery.ErasureDirectory(t.TempDir())
				r := erasable(t, cell, "v1", "v2").migratedRelease(t)
				urdr.WithErasureLedger(ledger)(r.app)
				run(t, r.app)
				aborted := 0
				for at := int64(1); ; at++ {
					account, id := fmt.Sprint("a", at), fmt.Sprint("forget-", at)
					r.passed(t, r.put(t, account, 7))
					ctx, crash := context.WithCancel(awaitCtx(t))
					f := &failing{Cell: cell, books: r.books, fail: func() error {
						if then == "retry" {
							return connect.NewError(connect.CodeUnavailable, "the answer was lost")
						}
						crash()
						return ctx.Err()
					}}
					f.at.Store(at)
					crashing := releaseOn(t, r.books, f, f, r.sent, "v1", "v2").withErasure(eraseFrom)
					urdr.WithErasureLedger(failingLedger{ledger, f})(crashing.app)
					op, err := ops.BeginErasure(ctx, crashing.accounts, account, id)
					if err == nil {
						err = op.Complete(ctx)
					}
					done := f.at.Load() > 0 // Nothing failed any more.
					if done && err != nil || then == "retry" && op != nil && err != nil {
						t.Fatalf("step %d: %v", at, err)
					}
					crash()
					if then == "abort" {
						found, err := ops.FindErasure(awaitCtx(t), r.app, id)
						if err == nil {
							err = found.Abort(awaitCtx(t))
						}
						if err == nil {
							aborted++
							r.passed(t, r.put(t, account, 1))
							r.wantTotals(t, account, 8, "v1", "v2")
							if end := ends(t, ledger)[id]; end != recovery.ErasureAborted {
								t.Errorf("step %d: the ledger says %q", at, end)
							}
							continue
						}
						// It had not begun, or it was decided.
						if code := connect.CodeOf(err); code != connect.CodeFailedPrecondition && code != connect.CodeNotFound {
							t.Fatalf("step %d: %v", at, err)
						}
					}
					if err := r.erase(t, id, account).Complete(awaitCtx(t)); err != nil {
						t.Fatalf("step %d: %v", at, err)
					}
					r.wantTotals(t, account, 0, "v1", "v2")
					if end := ends(t, ledger)[id]; end != recovery.ErasureDecided {
						t.Errorf("step %d: the ledger says %q", at, end)
					}
					if done {
						if (aborted > 0) != (then == "abort") || len(r.running(t)) != 0 {
							t.Errorf("%d operations were aborted, and %q still run", aborted, r.running(t))
						}
						return
					}
				}
			})
		})
	}
}

// What cannot succeed is refused before anything is erased.
func TestAnErasureThatCannotSucceed(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell, ctx := open(), awaitCtx(t)
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := erasable(t, cell, "v1").migratedRelease(t)
	run(t, r.app)
	r.passed(t, r.put(t, "1", 7))

	silent := releaseOn(t, r.books, r.books, cell, r.sent, "v1")
	_, err := ops.BeginErasure(ctx, silent.accounts, "1", "silent")
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "OnErase") {
		t.Error("a View that cannot erase:", err)
	}
	r.passed(t, r.put(t, "1", 1)) // It closed nothing.

	broken := errors.New("no such table")
	var calls atomic.Int64
	failing := releaseOn(t, r.books, r.books, cell, r.sent, "v1").withErasure(func(ctx context.Context, tx pgx.Tx, generation, account string) error {
		calls.Add(1)
		return errors.Join(eraseFrom(ctx, tx, generation, account), broken)
	})
	op := failing.erase(t, "broken", "1")
	if err := op.Complete(ctx); !errors.Is(err, broken) || calls.Load() != 1 || op.Decided() {
		t.Errorf("Complete = %v after %d calls, decided %t", err, calls.Load(), op.Decided())
	}
	r.wantTotals(t, "1", 8, "v1")
	// Another process has the right function, and can still abort.
	again, err := ops.FindErasure(ctx, r.app, "broken")
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Abort(ctx); err != nil {
		t.Fatal(err)
	}
	wantCode(t, op.Complete(ctx), connect.CodeFailedPrecondition)
	r.passed(t, r.put(t, "1", 1))

	// A View without tables cannot tell what it would have to erase.
	r.books.exec(t, `DELETE FROM urdr_view_generations`)
	op = r.erase(t, "lost", "1")
	wantCode(t, op.Complete(ctx), connect.CodeFailedPrecondition)
	if err := op.Abort(ctx); err != nil {
		t.Error(err)
	}
}

// An application without the View cannot erase there. It waits for the one that
// has it.
func TestAnErasureOfTwoApplications(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell, ctx := open(), awaitCtx(t)
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := erasable(t, cell, "v1").migratedRelease(t)
	run(t, r.app)
	r.passed(t, r.put(t, "1", 7))
	other := newFixtureFor(nil, func() urdr.Cell { return cell })
	op, err := ops.BeginErasure(ctx, other.accounts, "1", "both")
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- op.Complete(ctx) }()
	r.wantTotals(t, "1", 7, "v1")
	mine, err := ops.FindErasure(ctx, r.app, "both")
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(mine.Complete(ctx), <-ended); err != nil {
		t.Fatal(err)
	}
	r.wantTotals(t, "1", 0, "v1")
}

// A total over all accounts cannot lose one of them. So the View is built again
// without it. Another account still has an event that needs the former one.
func TestAnErasureThatNeedsARebuild(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		b := newBooks(t)
		b.exec(t, `CREATE TABLE ledger_v3 (account text PRIMARY KEY, total bigint NOT NULL)`)
		sent := &notices{keys: map[string]int{}}
		clear := func(ctx context.Context, tx pgx.Tx, generation, _ string) error {
			_, err := tx.Exec(ctx, `DELETE FROM ledger_`+generation)
			return err
		}
		r := releaseOn(t, b, b, cell, sent, "v1", "v2").withErasure(clear, urdr.WithRebuildAfterErase()).migratedRelease(t)
		run(t, r.app)
		r.passed(t, r.put(t, "1", 7))
		kept := r.put(t, "2", 5)
		r.passed(t, r.put(t, "3", 9))
		if err := r.erase(t, "forget", "1").Complete(ctx); err != nil {
			t.Fatal(err)
		}
		if got := len(sent.all()); got != 3 {
			t.Errorf("%d notices were sent before the decision, want 3", got)
		}
		r.wantTotals(t, "2", 0, "v1", "v2")
		if _, database := r.serving(t); database != "" {
			t.Errorf("%q is still public", database)
		}
		_, err := r.list(ctx, "2", kept)
		if urdr.AppliedStatusOf(err) != urdr.AppliedNotPublic {
			t.Error("a query without a public generation:", err)
		}
		// Commands go on, and what needs the View waits.
		r.put(t, "2", 1)
		if _, err := ops.BeginSwitch(ctx, r.views["v2"], "useless"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Error("a switch between useless generations:", err)
		}
		// One rebuild is enough for several erasures.
		if err := r.erase(t, "forget-3", "3").Complete(ctx); err != nil {
			t.Fatal(err)
		}
		waiting := r.put(t, "2", 1)

		next := releaseOn(t, b, b, cell, sent, "v3", "v1", "v2").withErasure(clear, urdr.WithRebuildAfterErase()).migratedRelease(t)
		run(t, next.app)
		op, err := ops.BeginRebuild(ctx, next.views["v3"], "rebuild")
		if err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx, func(context.Context, pgx.Tx) error { return nil }); err != nil {
			t.Fatal(err)
		}
		next.awaitNotice(t, waiting)
		if got := len(sent.all()); got != 5 {
			t.Errorf("%d notices were sent, want 5", got)
		}
		next.wantTotals(t, "1", 0, "v3")
		next.wantTotals(t, "3", 0, "v3")
		next.wantTotals(t, "2", 7, "v3")
		next.wantList(t, "2", waiting, 7)
	})
}

// Switches, erasures and commands run beside each other. Whoever comes second
// waits or is refused.
func TestErasuresBesideSwitches(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell, ctx := open(), awaitCtx(t)
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := erasable(t, cell, "v1", "v2").migratedRelease(t)
	run(t, r.app)
	kept := r.put(t, "kept", 5)
	for i := range 6 {
		r.put(t, fmt.Sprint(i), 1)
	}
	again := func(err error) bool { return connect.CodeOf(err) == connect.CodeUnavailable && ctx.Err() == nil }
	switched := make(chan error, 1)
	stop := make(chan struct{})
	go func() {
		to := []string{"v2", "v1"}
		for i := 0; ; i++ {
			select {
			case <-stop:
				switched <- nil
				return
			default:
			}
			op, err := ops.BeginSwitch(ctx, r.views[to[i%2]], fmt.Sprint("switch-", i))
			for again(err) {
				op, err = ops.BeginSwitch(ctx, r.views[to[i%2]], fmt.Sprint("switch-", i))
			}
			if err == nil {
				err = op.Complete(ctx, sameTotals)
			}
			if err != nil {
				switched <- err
				return
			}
		}
	}()
	for i := range 6 {
		op, err := ops.BeginErasure(ctx, r.accounts, fmt.Sprint(i), fmt.Sprint("forget-", i))
		for again(err) {
			op, err = ops.BeginErasure(ctx, r.accounts, fmt.Sprint(i), fmt.Sprint("forget-", i))
		}
		if err == nil {
			err = op.Complete(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	if err := <-switched; err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		r.wantTotals(t, fmt.Sprint(i), 0, "v1", "v2")
	}
	r.wantTotals(t, "kept", 5, "v1", "v2")
	r.wantList(t, "kept", kept, 5)
}

func TestOnEraseIsRegisteredOnce(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	r := erasable(t, open(), "v1", "v2")
	for name, register := range map[string]func(){
		"again for the View": func() { urdr.OnErase(r.views["v2"], r.accounts, eraseFrom) },
		"without a function": func() { urdr.OnErase(r.views["v1"], r.accounts, nil) },
		"a store that cannot erase": func() {
			view := urdr.NewTrackedView(r.app, "other", "v1", urdr.ViewStore[pgx.Tx](struct{ urdr.ViewStore[pgx.Tx] }{r.books}))
			urdr.OnErase(view, r.accounts, eraseFrom)
		},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			register()
		}()
	}
}

// Nothing is erased while a restore could still bring it back.
func TestAnErasureWaitsForItsLedger(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell, ctx := open(), awaitCtx(t)
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := erasable(t, cell, "v1").migratedRelease(t)
	ledger := &readOnly{ErasureLedger: recovery.ErasureDirectory(t.TempDir())}
	urdr.WithErasureLedger(ledger)(r.app)
	run(t, r.app)
	r.passed(t, r.put(t, "1", 7))
	full := errors.New("no space left")

	ledger.prepare = full
	op := r.erase(t, "one", "1")
	listed, err := adminClient(t, r.fixture).ListRunningErasures(ctx, &urdrv1.ListRunningErasuresRequest{})
	if err != nil || !listed.GetRecordedOutside() || len(listed.GetErasures()) != 1 || listed.GetErasures()[0].GetParticipants()[0].GetView() != "ledger" {
		t.Error("operators see", listed, err)
	}
	if err := op.Complete(ctx); !errors.Is(err, full) || op.Decided() {
		t.Errorf("decided %t without a record: %v", op.Decided(), err)
	}
	if err := op.Abort(ctx); !errors.Is(err, full) {
		t.Error("aborted without a record:", err)
	}
	_, err = r.deposit.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeUnavailable)
	ledger.prepare = nil
	if err := op.Abort(ctx); err != nil {
		t.Fatal(err)
	}
	r.passed(t, r.put(t, "1", 1))

	ledger.finish = full
	op = r.erase(t, "two", "1")
	if err := op.Complete(ctx); !errors.Is(err, full) || !op.Decided() {
		t.Errorf("decided %t: %v", op.Decided(), err)
	}
	r.wantTotals(t, "1", 8, "v1")
	ledger.finish = nil
	if err := op.Complete(ctx); err != nil {
		t.Fatal(err)
	}
	r.wantTotals(t, "1", 0, "v1")
	if got := ends(t, ledger); len(got) != 2 || got["one"] != recovery.ErasureAborted || got["two"] != recovery.ErasureDecided {
		t.Errorf("the ledger has %v", got)
	}
}

// Operators see an erasure while it runs, also one that holds back the events of
// an Action, and afterwards what became of it.
func TestTheStatusHasAnErasure(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell, ctx := open(), urdr.WithActor(awaitCtx(t), "user:42")
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	b := newBooks(t)
	r := releaseOn(t, b, b, cell, &notices{keys: map[string]int{}}, "v1").withErasure(eraseFrom, urdr.WithRebuildAfterErase()).migratedRelease(t)
	ledger := &readOnly{ErasureLedger: recovery.ErasureDirectory(t.TempDir()), finish: errors.New("away")}
	urdr.WithErasureLedger(ledger)(r.app)
	run(t, r.app)
	r.passed(t, r.put(t, "1", 7))
	runs := func(want ...ops.OperationStage) {
		t.Helper()
		st, err := ops.ReadStatus(ctx, r.app)
		if err != nil {
			t.Fatal(err)
		}
		var got []ops.OperationStage
		for _, op := range st.Operations {
			if op.Kind != ops.OperationStreamErasure || op.ID != "one" || op.StreamType != "account" || op.StreamID != "1" || time.Since(op.BegunAt) > time.Minute {
				t.Errorf("the status has %+v", op)
			}
			got = append(got, op.Stage)
		}
		if !slices.Equal(got, want) {
			t.Errorf("the status has the stages %q, want %q", got, want)
		}
	}
	op, err := ops.BeginErasure(ctx, r.accounts, "1", "one")
	if err != nil {
		t.Fatal(err)
	}
	runs(ops.StagePreparing)
	if err := op.Complete(ctx); !op.Decided() {
		t.Fatal(err)
	}
	runs(ops.StageDecided)
	ledger.finish = nil
	if err := op.Complete(ctx); err != nil {
		t.Fatal(err)
	}
	runs()
	wantHistory(t, r.app, urdrv1.RequestKind_REQUEST_KIND_STREAM_ERASURE, "one", "account-1",
		urdrv1.RunningOperation_STAGE_ERASED, urdrv1.RunningOperation_STAGE_DECIDED, urdrv1.RunningOperation_STAGE_PREPARING)

	if op, err = ops.BeginErasure(ctx, r.accounts, "2", "two"); err != nil {
		t.Fatal(err)
	}
	if err := op.Abort(ctx); err != nil {
		t.Fatal(err)
	}
	runs()
	wantHistory(t, r.app, urdrv1.RequestKind_REQUEST_KIND_STREAM_ERASURE, "two", "account-2",
		urdrv1.RunningOperation_STAGE_ABORTED, urdrv1.RunningOperation_STAGE_ABORTING, urdrv1.RunningOperation_STAGE_PREPARING)
}

// readOnly is a ledger that refuses some writes.
type readOnly struct {
	recovery.ErasureLedger
	prepare, finish error
}

func (l *readOnly) PrepareErasure(ctx context.Context, e recovery.Erasure) error {
	if l.prepare != nil {
		return l.prepare
	}
	return l.ErasureLedger.PrepareErasure(ctx, e)
}

func (l *readOnly) FinishErasure(ctx context.Context, e recovery.Erasure, result recovery.ErasureResult) error {
	if l.finish != nil {
		return l.finish
	}
	return l.ErasureLedger.FinishErasure(ctx, e, result)
}

// Another release may erase in another way, but not in the middle of an
// operation that the Cell has decided about.
func TestAnErasureKeepsItsWay(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell, ctx := open(), awaitCtx(t)
	if err := cell.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := erasable(t, cell, "v1").migratedRelease(t)
	ledger := &readOnly{ErasureLedger: recovery.ErasureDirectory(t.TempDir()), finish: errors.New("away")}
	urdr.WithErasureLedger(ledger)(r.app)
	run(t, r.app)
	r.passed(t, r.put(t, "1", 7))
	op := r.erase(t, "one", "1")
	if err := op.Complete(ctx); !op.Decided() {
		t.Fatal(err)
	}
	ledger.finish = nil
	next := releaseOn(t, r.books, r.books, cell, r.sent, "v1").withErasure(eraseFrom, urdr.WithRebuildAfterErase())
	urdr.WithErasureLedger(ledger)(next.app)
	wantCode(t, next.erase(t, "one", "1").Complete(ctx), connect.CodeFailedPrecondition)
	r.wantTotals(t, "1", 7, "v1")
	if err := op.Complete(ctx); err != nil {
		t.Fatal(err)
	}
	r.wantTotals(t, "1", 0, "v1")
}

// forgetful is an application's own ViewStore that does not know a field of the
// authority.
type forgetful struct{ *books }

func (f forgetful) Save(ctx context.Context, tx pgx.Tx, view string, a urdr.ViewAuthority) error {
	a.Reconciled = ""
	return f.books.Save(ctx, tx, view, a)
}

func TestARegistrationNeedsTheWholeAuthority(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	p := processOn(b, forgetful{b}, open(), "ledger", "v1", nil)
	if err := p.app.Migrate(awaitCtx(t)); err == nil || !strings.Contains(err.Error(), "Reconciled") {
		t.Error("Migrate =", err)
	}
}
