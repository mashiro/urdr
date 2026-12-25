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
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	pgreceipts "github.com/mashiro/urdr/receipts/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// parked returns the parked streams of a follower.
func parked(t *testing.T, c urdr.Cell, name string) []*urdrv1.DeliveryFailure {
	t.Helper()
	out, err := c.ListParked(t.Context(), urdrv1.ListParkedRequest_builder{Subscriber: name}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return out.GetStreams()
}

// With one worker for each and one connection to the application's database, an
// Action that waits must leave both to the View. Otherwise neither goes on.
func TestAWaitingActionLeavesTheOnlySlotToTheView(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		pool := postgrestest.Pool(t, 1)
		b := &books{pgreceipts.NewViews(pool), pool}
		b.exec(t, pgreceipts.ViewSchema+ledgerTables)
		f := newFixtureFor(nil, func() urdr.Cell { return cell })
		view := urdr.NewTrackedView(f.app, "ledger", "v1", b, urdr.WithWorkers(1))
		urdr.ProjectBatch(view, f.accounts, applyTo("v1"), movements()...)
		// No retry of a failure, so a wait that counted as one would end here.
		action := urdr.NewAction(f.app, "notices", urdr.WithWorkers(1), urdr.WithMaxRetries(0), urdr.WithMaxParked(2))
		var early, sent, others atomic.Int64
		urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "notice", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			// The handler has the only connection for itself.
			var n int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM ledger_v1 WHERE account = $1`, a.ID).Scan(&n); err != nil {
				return err
			}
			if n == 0 {
				early.Add(1)
			}
			sent.Add(1)
			return nil
		}, urdr.WithPublicView(view))
		urdr.On(action, f.accounts, (*testv1.AccountEvent).GetWithdrawn, "other", func(context.Context, urdr.ActionContext, *testv1.Withdrawn) error {
			others.Add(1)
			return nil
		})
		if err := f.app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := ops.Pause(t.Context(), view); err != nil {
			t.Fatal(err)
		}
		run(t, f.app)
		// More streams wait on a shard than may be parked there.
		var tokens []string
		for i := range 20 {
			out, err := f.deposit.Execute(t.Context(), depositReq(fmt.Sprint(i), 1))
			if err != nil {
				t.Fatal(err)
			}
			tokens = append(tokens, out.Token)
		}
		eventually(t, "a stream waits", func() bool { return len(parked(t, cell, "notices")) > 0 })
		for _, p := range parked(t, cell, "notices") {
			if p.GetFailures() != 0 || p.GetPosition() != "" && !p.GetWaiting() || p.GetPosition() != "" && !strings.Contains(p.GetError(), "ledger") {
				t.Error("the waiting event is", p)
			}
		}
		if err := action.Err(); err != nil {
			t.Error("waiting is an error:", err)
		}
		if err := ops.Resume(t.Context(), view); err != nil {
			t.Fatal(err)
		}
		for _, token := range tokens {
			if err := action.Await(awaitCtx(t), token); err != nil {
				t.Fatal(err)
			}
		}
		if early.Load() != 0 || sent.Load() < 20 {
			t.Errorf("%d notices, %d of them early", sent.Load(), early.Load())
		}
		out, err := f.withdraw.Execute(t.Context(), testv1.WithdrawRequest_builder{AccountId: "1", Amount: 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if err := action.Await(awaitCtx(t), out.Token); err != nil || others.Load() == 0 {
			t.Error("the handler without a condition:", others.Load(), err)
		}
	})
}

// A stream that waits holds back itself alone.
func TestAWaitingStreamHoldsBackNoOther(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		b := newBooks(t)
		f := newFixtureFor(nil, func() urdr.Cell { return cell })
		blocked := errors.New("this account cannot be applied yet")
		var repaired atomic.Bool
		view := urdr.NewTrackedView(f.app, "ledger", "v1", b, urdr.WithMaxBackoff(50*time.Millisecond))
		urdr.ProjectBatch(view, f.accounts, func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
			if !repaired.Load() && slices.ContainsFunc(batch, func(e accountEnvelope) bool { return e.ID == "bad" }) {
				return blocked
			}
			return applyTo("v1")(ctx, tx, batch)
		}, movements()...)
		sent := make(chan string, 100)
		action := urdr.NewAction(f.app, "notices")
		urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "notice", func(_ context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			sent <- a.ID
			return nil
		}, urdr.WithAppliedView(view))
		if err := f.app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		run(t, f.app)
		p := &trackedProcess{fixture: f}
		bad := p.put(t, "bad", 1)
		for i := range 8 { // Some of them share its shard.
			if err := action.Await(awaitCtx(t), p.put(t, fmt.Sprint(i), 1)); err != nil {
				t.Fatal(err)
			}
		}
		if waiting := parked(t, cell, "notices"); len(waiting) != 1 || waiting[0].GetStreamId() != "bad" || !waiting[0].GetWaiting() {
			t.Error("the parked streams are", waiting)
		}
		repaired.Store(true)
		if err := action.Await(awaitCtx(t), bad); err != nil {
			t.Fatal(err)
		}
		close(sent)
		n := 0
		for range sent {
			n++
		}
		if n != 9 {
			t.Errorf("%d notices, want 9", n)
		}
	})
}

// Evidence of any named generation is enough when the condition is only that the
// update has been applied, and only that of the public one otherwise.
func TestAnActionWaitsForTheGenerationItNames(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		b := newBooks(t)
		f := newFixtureFor(nil, func() urdr.Cell { return cell })
		var views []*urdr.TrackedView[pgx.Tx]
		for _, g := range []string{"v1", "v2"} {
			view := urdr.NewTrackedView(f.app, "ledger", g, b)
			urdr.ProjectBatch(view, f.accounts, applyTo(g), movements()...)
			views = append(views, view)
		}
		actions := map[string]*urdr.Action{}
		for name, condition := range map[string]urdr.ActionOption{
			"either": urdr.WithAppliedView(views[0], views[1]), "second": urdr.WithAppliedView(views[1]),
			"public": urdr.WithPublicView(views[0], views[1]), "unknown": urdr.WithPublicView(views[1]),
		} {
			actions[name] = urdr.NewAction(f.app, name)
			urdr.On(actions[name], f.accounts, (*testv1.AccountEvent).GetDeposited, name, func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, condition)
		}
		if err := f.app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := ops.Pause(t.Context(), views[0]); err != nil {
			t.Fatal(err)
		}
		run(t, f.app)
		p := &trackedProcess{fixture: f}
		token := p.put(t, "1", 7)
		for _, name := range []string{"either", "second"} {
			if err := actions[name].Await(awaitCtx(t), token); err != nil {
				t.Fatal(name, err)
			}
		}
		// v1 is public and has not applied it.
		for name, why := range map[string]urdr.AppliedStatus{"public": urdr.AppliedWaiting, "unknown": urdr.AppliedNotPublic} {
			eventually(t, name+" waits", func() bool { return len(parked(t, cell, name)) == 1 })
			if err := parked(t, cell, name)[0]; !err.GetWaiting() || !strings.Contains(err.GetError(), map[urdr.AppliedStatus]string{
				urdr.AppliedWaiting: "has not applied", urdr.AppliedNotPublic: "no public generation"}[why]) {
				t.Errorf("%s: %v", name, err)
			}
		}
		if err := ops.Resume(t.Context(), views[0]); err != nil {
			t.Fatal(err)
		}
		if err := actions["public"].Await(awaitCtx(t), token); err != nil {
			t.Fatal(err)
		}
		if len(parked(t, cell, "unknown")) != 1 {
			t.Error("an Action went on that does not know the public generation")
		}
	})
}

// Waiting does not help for evidence that never comes.
func TestAnActionFailsWithoutTheEvidence(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		sql  string
		want urdr.AppliedStatus
	}{
		"omitted": {`UPDATE urdr_view_results SET result = 'omitted'`, urdr.AppliedOmitted},
		"lost":    {`DELETE FROM urdr_view_results`, urdr.AppliedLost},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			overBoth(t, func(t *testing.T, cell urdr.Cell) {
				r := newLedger(t, cell, "v1")
				if err := ops.Pause(t.Context(), r.notices); err != nil {
					t.Fatal(err)
				}
				run(t, r.app)
				token := r.put(t, "1", 7)
				if err := r.view.Await(awaitCtx(t), token); err != nil {
					t.Fatal(err)
				}
				r.books.exec(t, tc.sql)
				if err := ops.Resume(t.Context(), r.notices); err != nil {
					t.Fatal(err)
				}
				eventually(t, "the Action fails", func() bool { return r.notices.Err() != nil })
				if err := r.notices.Err(); urdr.AppliedStatusOf(err) != tc.want {
					t.Errorf("the Action fails with %v, want %v", err, tc.want)
				}
				eventually(t, "the Cell knows it", func() bool {
					p := parked(t, cell, "notices")
					return len(p) == 1 && !p[0].GetWaiting() && p[0].GetFailures() > 0
				})
				r.wantSent(t, 0)
			})
		})
	}
}

// away is an application's database that cannot be reached.
type away struct {
	*books
	gone atomic.Bool
}

func (a *away) Snapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	if a.gone.Load() {
		return errors.New("connection refused")
	}
	return a.books.Snapshot(ctx, fn)
}

func TestAnActionWaitsForTheDatabase(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell := open()
	b := newBooks(t)
	db := &away{books: b}
	r := releaseOn(t, b, db, cell, &notices{keys: map[string]int{}}, "v1")
	r.migrated(t)
	db.gone.Store(true)
	run(t, r.app)
	token := r.put(t, "1", 7)
	eventually(t, "the event waits", func() bool {
		p := parked(t, cell, "notices")
		return len(p) == 1 && p[0].GetWaiting()
	})
	r.wantSent(t, 0)
	db.gone.Store(false)
	r.awaitNotice(t, token)
	r.wantSent(t, 1)
}

func TestConditionsThatCannotHoldAreRefused(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell := open()
	b := newBooks(t)
	action := func(name string, viewStart, start urdr.StartPosition, on func(*urdr.Action, *trackedProcess, urdr.ActionOption)) error {
		p := processOn(b, b, cell, name, "v1", nil, urdr.WithStart(viewStart))
		a := urdr.NewAction(p.app, name+"-notices", urdr.WithStart(start))
		on(a, p, urdr.WithPublicView(p.view))
		return p.app.Migrate(t.Context())
	}
	nothing := func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }
	deposited := func(a *urdr.Action, p *trackedProcess, o urdr.ActionOption) {
		urdr.On(a, p.accounts, (*testv1.AccountEvent).GetDeposited, "deposit-of-"+t.Name()+fmt.Sprintf("%p", a), nothing, o)
	}
	process(b, cell, "v1", nil).migrated(t).put(t, "1", 7)
	if err := action("late", urdr.FromNow(), urdr.FromBeginning(), deposited); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "before the View") {
		t.Error("events from before the View:", err)
	}
	if err := action("both-late", urdr.FromNow(), urdr.FromNow(), deposited); err != nil {
		t.Error("both start now:", err)
	}
	if err := action("other-case", urdr.FromBeginning(), urdr.FromBeginning(), func(a *urdr.Action, p *trackedProcess, o urdr.ActionOption) {
		urdr.On(a, p.accounts, (*testv1.AccountEvent).GetOpened, "opened", func(context.Context, urdr.ActionContext, *testv1.Opened) error { return nil }, o)
	}); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "does not apply all") {
		t.Error("a case that the View leaves out:", err)
	}
}

func TestConditionsPanicOnMisuse(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	cell := open()
	b := newBooks(t)
	p, other := process(b, cell, "v1", nil), process(b, cell, "v1", nil)
	stock := urdr.NewTrackedView(p.app, "stock", "v1", b)
	n := 0
	on := func(opts ...urdr.ActionOption) {
		n++
		urdr.On(urdr.NewAction(p.app, fmt.Sprint("action-", n)), p.accounts, (*testv1.AccountEvent).GetDeposited, fmt.Sprint("id-", n),
			func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, opts...)
	}
	for name, misuse := range map[string]func(){
		"no View":               func() { urdr.WithPublicView[pgx.Tx](nil) },
		"no generation":         func() { urdr.WithPublicView(p.view, nil) },
		"two Views in one":      func() { urdr.WithAppliedView(p.view, stock) },
		"a generation twice":    func() { urdr.WithAppliedView(p.view, p.view) },
		"the same View twice":   func() { on(urdr.WithPublicView(p.view), urdr.WithAppliedView(p.view)) },
		"a View of another App": func() { on(urdr.WithPublicView(other.view)) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			misuse()
		}()
	}
	on(urdr.WithPublicView(p.view), urdr.WithAppliedView(stock))
}
