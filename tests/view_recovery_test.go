package urdr_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

func TestRecoverViewOmissions(t *testing.T) {
	overRestores(t, func(t *testing.T, c urdr.Cell, restore func() urdr.Cell) {
		ctx := awaitCtx(t)
		before := newFixtureFor(nil, func() urdr.Cell { return c })
		before.migrate(t)
		ledger := recovery.SkipDirectory(t.TempDir())
		save := func(id string, amount int64, result recovery.SkipResult) recovery.ViewSkip {
			t.Helper()
			out, err := before.deposit.Execute(ctx, depositReq(id, amount))
			if err != nil {
				t.Fatal(err)
			}
			s := recovery.ViewSkip{Source: c.PositionInfo().GetSource(), Epoch: c.Epoch(), Operation: id, View: "ledger", Generation: "lost", Position: endOf(t, out.Token)}
			if err := ledger.PrepareSkip(ctx, skipLedgerID(t, ledger), s); err != nil {
				t.Fatal(err)
			}
			if result != recovery.Preparing {
				if err := ledger.FinishSkip(ctx, skipLedgerID(t, ledger), s, result); err != nil {
					t.Fatal(err)
				}
			}
			return s
		}
		unknown := save("unknown", 2, recovery.Preparing)
		omitted := save("excluded", 7, recovery.Omitted)
		save("replay", 5, recovery.Applied)
		erased := save("deleted", 3, recovery.Omitted)
		if err := before.accounts.Delete(ctx, "deleted"); err != nil {
			t.Fatal(err)
		}
		after := restore()
		b := newBooks(t)
		owner := func() *trackedProcess {
			p := process(b, after, "v2", nil)
			if err := ops.AllowOmissions(t.Context(), p.view, ledger); err != nil {
				t.Fatal(err)
			}
			return p
		}
		if err := owner().app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("unconfirmed omission: %v", err)
		}
		if err := ledger.FinishSkip(ctx, skipLedgerID(t, ledger), unknown, recovery.Applied); err != nil {
			t.Fatal(err)
		}
		owner().migrated(t)
		// Registration can lose its answer after restoring the prohibition.
		p := owner().migrated(t)
		if err := ops.Resume(ctx, p.view); err != nil {
			t.Fatal(err)
		}
		stop := run(t, p.app)
		later := p.put(t, "excluded", 11)
		if err := p.view.Await(ctx, later); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, p.app)
		stop()
		if got := b.total(t, "v2", "excluded"); got != 11 {
			t.Errorf("omitted update ran: total %d", got)
		}
		if got := b.total(t, "v2", "replay"); got != 5 {
			t.Errorf("applied receipt without the update: total %d", got)
		}
		for _, s := range []recovery.ViewSkip{omitted, erased} {
			var count int
			if err := b.pool.QueryRow(ctx, "SELECT count(*) FROM urdr_view_results WHERE position=$1 AND result='omitted'", s.Position).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if (s == omitted && count != 1) || (s == erased && count != 0) {
				t.Errorf("%s has %d prohibitions", s.Operation, count)
			}
		}
		waiter := owner()
		action := urdr.NewAction(waiter.app, "notices")
		urdr.On(action, waiter.accounts, (*testv1.AccountEvent).GetDeposited, "notify", func(context.Context, urdr.ActionContext, *testv1.Deposited) error { return nil }, urdr.WithPublicView(waiter.view))
		if err := waiter.app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("admitted an Action waiting on a recovered omission: %v", err)
		}
	})
}

func TestRecoverOmissionsInTheSameGeneration(t *testing.T) {
	for _, result := range []recovery.SkipResult{recovery.Omitted, recovery.Applied} {
		t.Run(string(result), func(t *testing.T) {
			ctx := t.Context()
			_, open := testStore(t)
			c := open()
			b := newBooks(t)
			ledger := recovery.SkipDirectory(t.TempDir())
			p := process(b, c, "v1", nil)
			if err := ops.AllowOmissions(t.Context(), p.view, ledger); err != nil {
				t.Fatal(err)
			}
			p.migrated(t)
			pos := endOf(t, p.put(t, "a", 5))
			var id string
			if err := b.pool.QueryRow(ctx, "SELECT id FROM urdr_view_generations WHERE view='ledger'").Scan(&id); err != nil {
				t.Fatal(err)
			}
			s := recovery.ViewSkip{Source: c.PositionInfo().GetSource(), Epoch: c.Epoch(), Operation: "operator", View: "ledger", Generation: id, Position: pos}
			if err := ledger.PrepareSkip(ctx, skipLedgerID(t, ledger), s); err != nil {
				t.Fatal(err)
			}
			if err := ledger.FinishSkip(ctx, skipLedgerID(t, ledger), s, result); err != nil {
				t.Fatal(err)
			}
			// An erasure is final, whatever the operator did before.
			b.exec(t, "INSERT INTO urdr_view_results (view, generation_id, position, result) VALUES ('ledger', $1, $2, 'erased')", id, pos)
			erased := process(b, c, "v1", nil)
			if err := ops.AllowOmissions(t.Context(), erased.view, ledger); err != nil {
				t.Fatal(err)
			}
			if err := erased.app.Migrate(ctx); err != nil {
				t.Errorf("a View without the erased event: %v", err)
			}
			var kept string
			if err := b.pool.QueryRow(ctx, "SELECT result FROM urdr_view_results WHERE position=$1", pos).Scan(&kept); err != nil || kept != "erased" {
				t.Errorf("the evidence of the erased event is %q, %v", kept, err)
			}
			b.exec(t, "DELETE FROM urdr_view_results WHERE position=$1", pos)
			next := process(b, c, "v1", nil)
			if err := ops.AllowOmissions(t.Context(), next.view, ledger); err != nil {
				t.Fatal(err)
			}
			err := next.app.Migrate(ctx)
			if result == recovery.Applied {
				wantCode(t, err, connect.CodeFailedPrecondition)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var count int
			if err := b.pool.QueryRow(ctx, "SELECT count(*) FROM urdr_view_results WHERE generation_id=$1 AND position=$2 AND result='omitted'", id, pos).Scan(&count); err != nil || count != 1 {
				t.Fatal("missing recovered result", count, err)
			}
			b.exec(t, "UPDATE urdr_view_results SET result='applied' WHERE position=$1", pos)
			again := process(b, c, "v1", nil)
			if err := ops.AllowOmissions(t.Context(), again.view, ledger); err != nil {
				t.Fatal(err)
			}
			wantCode(t, again.app.Migrate(ctx), connect.CodeDataLoss)
		})
	}
}

// A backup after reservation but before release must not pin a rebuild
// forever when the decision is known outside that backup.
func TestRecoverReservedOmission(t *testing.T) {
	overRestores(t, func(t *testing.T, c urdr.Cell, restore func() urdr.Cell) {
		ctx := awaitCtx(t)
		ledger := recovery.SkipDirectory(t.TempDir())
		b := newBooks(t)
		p := process(b, c, "v1", nil)
		if err := ops.AllowOmissions(t.Context(), p.view, ledger); err != nil {
			t.Fatal(err)
		}
		p.migrated(t)
		var generation string
		if err := b.pool.QueryRow(ctx, "SELECT id FROM urdr_view_generations WHERE view='ledger'").Scan(&generation); err != nil {
			t.Fatal(err)
		}
		s := recovery.ViewSkip{Source: c.PositionInfo().GetSource(), Epoch: c.Epoch(), Operation: "pin", View: "ledger", Generation: generation, Position: endOf(t, p.put(t, "a", 7))}
		if _, err := c.ReserveOmission(ctx, v.ReserveOmissionRequest_builder{SourceEpoch: s.Epoch, OperationId: s.Operation, Subscriber: "ledger@v1", Generation: s.Generation, Position: s.Position}.Build()); err != nil {
			t.Fatal(err)
		}
		if err := ledger.PrepareSkip(ctx, skipLedgerID(t, ledger), s); err != nil {
			t.Fatal(err)
		}
		after := restore()
		owner := func() *trackedProcess {
			next := process(b, after, "v2", nil)
			if err := ops.AllowOmissions(t.Context(), next.view, ledger); err != nil {
				t.Fatal(err)
			}
			return next
		}
		if err := owner().app.Migrate(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("unfinished decision: %v", err)
		}
		checkOmissions(t, after, "pin", false)
		if err := ledger.FinishSkip(ctx, skipLedgerID(t, ledger), s, recovery.Omitted); err != nil {
			t.Fatal(err)
		}
		owner().migrated(t)
		checkOmissions(t, after, "", true)
		replacement := owner().migrated(t)
		if _, err := ops.BeginRebuild(ctx, replacement.view, "rebuild"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAnotherSkipLedgerIsRefusedForANewGeneration(t *testing.T) {
	overRestores(t, func(t *testing.T, c urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		path := t.TempDir()
		migrate := func(c urdr.Cell, version, dir string) error {
			p := process(b, c, version, nil)
			if err := ops.AllowOmissions(t.Context(), p.view, recovery.SkipDirectory(dir)); err != nil {
				t.Fatal(err)
			}
			return p.app.Migrate(t.Context())
		}
		if err := migrate(c, "v1", path); err != nil {
			t.Fatal(err)
		}
		after := restore()
		wantCode(t, migrate(after, "v2", t.TempDir()), connect.CodeFailedPrecondition)
		// The refused contract stays with the name v2 in the application's database.
		if err := migrate(after, "v3", path); err != nil {
			t.Fatal(err)
		}
	})
}
