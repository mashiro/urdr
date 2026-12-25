package viewtest

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/ops"
	pgreceipts "github.com/mashiro/urdr/receipts/postgres"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// RunErasures erases an account and then goes back to backups from before, of
// the Cell, of the application's database and of both. The account must not come
// back.
func RunErasures(t *testing.T, open func(*testing.T) celltest.Storage) {
	t.Helper()
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) { runErasures(t, open(t), over == "http") })
	}
}

// ledger is an App with one generation of the View "ledger", which keeps the
// deposits of each account.
type ledger struct {
	app      *urdr.App
	accounts *urdr.Stream[account, *testv1.AccountEvent]
	deposit  *urdr.Command[account, *testv1.DepositRequest]
	view     *urdr.TrackedView[pgx.Tx]
	calls    int
}

func startLedger(c urdr.Cell, pool *pgxpool.Pool, generation string, erase bool, opts ...urdr.Option) *ledger {
	l := &ledger{app: urdr.New(c, opts...)}
	l.accounts = testv1.NewAccountStream[account](l.app)
	l.deposit = urdr.NewCommand(l.accounts, (*testv1.DepositRequest).GetAccountId, func(_ account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build()}.Build()), nil
	})
	l.view = urdr.NewTrackedView(l.app, "ledger", generation, pgreceipts.NewViews(pool))
	urdr.ProjectBatch(l.view, l.accounts, func(ctx context.Context, tx pgx.Tx, batch []envelope) error {
		for _, e := range batch {
			if _, err := tx.Exec(ctx, `INSERT INTO deposits VALUES ($1, $2, $3)`, generation, e.ID, e.Event.GetDeposited().GetAmount()); err != nil {
				return err
			}
		}
		return nil
	})
	if erase {
		urdr.OnErase(l.view, l.accounts, func(ctx context.Context, tx pgx.Tx, generation, id string) error {
			l.calls++
			_, err := tx.Exec(ctx, `DELETE FROM deposits WHERE generation = $1 AND account = $2`, generation, id)
			return err
		})
	}
	return l
}

func (l *ledger) put(t *testing.T, id string, amount int64) string {
	t.Helper()
	out, err := l.deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: id, Amount: amount}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return out.Token
}

// run works until stop returns, or the test ends.
func (l *ledger) run(t *testing.T) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var work sync.WaitGroup
	work.Go(func() { l.app.Run(ctx) })
	return func() {
		cancel()
		work.Wait()
	}
}

func (l *ledger) erase(t *testing.T, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	op, err := ops.BeginErasure(ctx, l.accounts, id, "forget-"+id)
	if err == nil {
		err = op.Complete(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// wantRows compares the deposits of all generations, as "generation:account".
func wantRows(t *testing.T, what string, pool *pgxpool.Pool, want ...string) {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT DISTINCT generation || ':' || account FROM deposits ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := pgx.CollectRows(rows, pgx.RowTo[string]); err != nil || !slices.Equal(got, want) {
		t.Errorf("%s: the tables have %q, %v; want %q", what, got, err, want)
	}
}

func refusedWith(t *testing.T, what string, err error, part string) {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), part) {
		t.Errorf("%s: %v, want a refusal that names %s", what, err, part)
	}
}

func runErasures(t *testing.T, s celltest.Storage, http bool) {
	ctx := t.Context()
	opened := func(s celltest.Storage) urdr.Cell {
		t.Helper()
		c, err := s.Open(ctx)
		if err == nil && http {
			c, err = remotetest.Cell(t, c)
		}
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	pool := postgrestest.Pool(t)
	if _, err := pool.Exec(ctx, pgreceipts.ViewSchema+`CREATE TABLE deposits (generation text, account text, amount bigint)`); err != nil {
		t.Fatal(err)
	}
	record := recovery.ErasureDirectory(t.TempDir())
	recorded := urdr.WithErasureLedger(record)
	first := startLedger(opened(s), pool, "v1", true, recorded)
	stop := first.run(t)
	for _, id := range []string{"early", "gone", "kept"} {
		token := first.put(t, id, 7)
		if err := first.view.Await(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	stop()
	restoreFirst := s.Backup(t)
	first = startLedger(opened(s), pool, "v1", true, recorded) // The copy can end older connections.
	stop = first.run(t)
	first.erase(t, "early")
	stop()
	restoreCell, restoreViews := s.Backup(t), postgrestest.Backup(t, pool)

	cell := opened(s) // The copy can end older connections.
	l := startLedger(cell, pool, "v1", true, recorded)
	stop = l.run(t)
	refusedWith(t, "a deletion past the ledger", l.accounts.Delete(ctx, "kept"), "BeginErasure")
	l.erase(t, "gone")
	wantRows(t, "after the erasure", pool, "v1:kept")
	bare := startLedger(cell, pool, "v1", true)
	_, err := ops.BeginErasure(ctx, bare.accounts, "kept", "bare")
	refusedWith(t, "an erasure without the ledger", err, "ledger")
	unfinished, err := ops.BeginErasure(ctx, l.accounts, "kept", "open")
	if err != nil {
		t.Fatal(err)
	}
	found, err := ops.FindErasure(ctx, bare.app, "open")
	if err != nil {
		t.Fatal(err)
	}
	refusedWith(t, "completing it without the ledger", found.Complete(ctx), "WithErasureLedger")
	refusedWith(t, "aborting it without the ledger", found.Abort(ctx), "WithErasureLedger")
	if now, err := cell.ReadErasure(ctx, urdrv1.ReadErasureRequest_builder{OperationId: "open"}.Build()); err != nil || now.GetErasure().GetStage() != urdrv1.StreamErasure_STAGE_PREPARING {
		t.Error("a process without the ledger changed the operation:", now, err)
	}
	if err := unfinished.Abort(ctx); err != nil {
		t.Error(err)
	}
	stop()
	ends := map[string]recovery.ErasureResult{}
	if err := record.VisitErasures(ctx, func(e recovery.Erasure, r recovery.ErasureResult) error {
		if e.Source != cell.PositionInfo().GetSource() || e.Epoch != cell.PositionInfo().GetEpoch() || !slices.Equal(e.Views, []string{"ledger"}) {
			t.Errorf("recorded %+v", e)
		}
		ends[e.Operation+" "+e.StreamID] = r
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(ends) != 3 || ends["forget-early early"] != recovery.ErasureDecided || ends["forget-gone gone"] != recovery.ErasureDecided || ends["open kept"] != recovery.ErasureAborted {
		t.Errorf("the ledger has %v", ends)
	}

	// Only the application's database goes back.
	views := restoreViews()
	wantRows(t, "the database alone, restored", views, "v1:gone", "v1:kept")
	refusedWith(t, "erasing again without the ledger", ops.ReapplyErasures(ctx, startLedger(cell, views, "v1", true).app), "WithErasureLedger")
	refusedWith(t, "erasing again without OnErase", ops.ReapplyErasures(ctx, startLedger(cell, views, "v1", false, recorded).app), "OnErase")
	again := startLedger(cell, views, "v1", true, recorded)
	for range 2 {
		if err := ops.ReapplyErasures(ctx, again.app); err != nil {
			t.Fatal(err)
		}
	}
	if again.calls != 1 {
		t.Errorf("erased %d times, want once", again.calls)
	}
	wantRows(t, "the database alone, erased again", views, "v1:kept")

	// A backup from before the first erasure does not know of the ledger, so only
	// the App can see that nobody has read it.
	forgotten := restoreFirst()
	isolateAndResume(t, forgotten, recovery.NewEpoch())
	late := urdr.New(opened(forgotten), recorded)
	mail, sent := urdr.NewView(late, "mail"), atomic.Int64{}
	urdr.Observe(mail, testv1.NewAccountStream[account](late), func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error {
		sent.Add(1)
		return nil
	})
	refusedWith(t, "a Cell that nobody reconciled", late.Migrate(ctx), "Reconcile")
	stop = (&ledger{app: late}).run(t)
	for deadline := time.Now().Add(20 * time.Second); mail.Err() == nil && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	refusedWith(t, "a worker of that Cell", mail.Err(), "Reconcile")
	stop()
	if n := sent.Load(); n != 0 {
		t.Errorf("a worker handled %d events of a Cell that nobody reconciled", n)
	}

	// Both go back. Nobody has to ask for the Views.
	copied, epoch := restoreCell(), recovery.NewEpoch()
	reconcileAndResume(t, copied, epoch, record)
	views, cell = restoreViews(), opened(copied)
	wantRows(t, "both restored", views, "v1:gone", "v1:kept")
	refusedWith(t, "a View without the ledger", startLedger(cell, views, "v2", true).app.Migrate(ctx), "WithErasureLedger")
	refusedWith(t, "a View without OnErase", startLedger(cell, views, "v2", false, recorded).app.Migrate(ctx), "OnErase")
	if err := startLedger(cell, views, "v1", true, recorded).app.Migrate(ctx); !urdr.BeforeRestore(err) {
		t.Error("the generation from before the restore:", err)
	}
	wantRows(t, "the generation that nobody uses any more", views, "v1:kept")
	next := startLedger(cell, views, "v2", true, recorded)
	if err := next.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ops.Resume(ctx, next.view); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, next.app)
	if err := next.view.Await(ctx, next.put(t, "kept", 1)); err != nil {
		t.Fatal(err)
	}
	wantRows(t, "the new generation", views, "v1:kept", "v2:kept")
	if next.calls != 0 {
		t.Errorf("a second registration erased %d times again", next.calls)
	}
}
