// Package viewtest checks tracked Views on a storage that a test can copy. The
// Views are in PostgreSQL, always in another database than the Cell's.
package viewtest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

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
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// RunBranches opens two Cells that were restored from one backup. They have the
// same source and the same past, and then commit other events as the same
// version of the same stream. With sameKeys the storage also gives them the same
// place in the log. A View of one Cell must never answer for the other.
func RunBranches(t *testing.T, sameKeys bool, open func(*testing.T) celltest.Storage) {
	t.Helper()
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) { runBranches(t, open(t), over == "http", sameKeys) })
	}
}

type account struct{}

func (a account) Apply(*testv1.AccountEvent) account { return a }

type envelope = urdr.Envelope[*testv1.AccountEvent]

// process is an App with one tracked View whose rows are the events it applied.
type process struct {
	app   *urdr.App
	put   func(t *testing.T, amount int64) string
	view  *urdr.TrackedView[pgx.Tx]
	query urdr.AppliedHandler[*testv1.ListLedgerRequest, *testv1.ListLedgerResponse]
}

func start(c urdr.Cell, pool *pgxpool.Pool, name, generation string) *process {
	app := urdr.New(c)
	accounts := testv1.NewAccountStream[account](app)
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, func(_ account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build()}.Build()), nil
	})
	p := &process{app: app, view: urdr.NewTrackedView(app, name, generation, pgreceipts.NewViews(pool))}
	p.put = func(t *testing.T, amount int64) string {
		t.Helper()
		out, err := deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: "a", Amount: amount}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.Token
	}
	urdr.ProjectBatch(p.view, accounts, func(ctx context.Context, tx pgx.Tx, batch []envelope) error {
		for _, e := range batch {
			if _, err := tx.Exec(ctx, `INSERT INTO applied VALUES ($1, $2)`, name, e.Event.GetDeposited().GetAmount()); err != nil {
				return err
			}
		}
		return nil
	})
	p.query = urdr.AppliedQuery(p.view, (*testv1.ListLedgerRequest).GetAfter, func(ctx context.Context, tx pgx.Tx, _ *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
		amounts, err := applied(ctx, tx, name)
		return testv1.ListLedgerResponse_builder{Amounts: amounts}.Build(), err
	})
	return p
}

type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func applied(ctx context.Context, db queryer, name string) ([]int64, error) {
	rows, err := db.Query(ctx, `SELECT amount FROM applied WHERE view = $1 ORDER BY amount`, name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (p *process) list(t *testing.T, token string) ([]int64, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	res, err := p.query(ctx, testv1.ListLedgerRequest_builder{After: token}.Build())
	return res.GetAmounts(), err
}

func (p *process) wantList(t *testing.T, token string, want ...int64) {
	t.Helper()
	if got, err := p.list(t, token); err != nil || !slices.Equal(got, want) {
		t.Errorf("the query with token %q = %v, %v; want %v", token, got, err, want)
	}
}

// wantClosed checks that the process neither answers from the application's
// database nor registers there.
func (p *process) wantClosed(t *testing.T, what, token string) {
	t.Helper()
	status, err := p.view.Applied(t.Context(), token)
	if status != urdr.AppliedUnknown || !urdr.BeforeRestore(err) {
		t.Errorf("%s: Applied = %v, %v", what, status, err)
	}
	for _, after := range []string{token, ""} {
		if got, err := p.list(t, after); got != nil || !urdr.BeforeRestore(err) {
			t.Errorf("%s: the query with token %q = %v, %v", what, after, got, err)
		}
	}
	if err := p.app.Migrate(t.Context()); !urdr.BeforeRestore(err) {
		t.Errorf("%s: Migrate = %v", what, err)
	}
}

// run registers the View, lets it go on after a restore and runs it.
func (p *process) run(t *testing.T) {
	t.Helper()
	if err := p.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := ops.Resume(t.Context(), p.view); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, p.app)
}

func runBranches(t *testing.T, s celltest.Storage, http, sameKeys bool) {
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
	original := opened(s)
	if err := original.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	pool := postgrestest.Pool(t)
	if _, err := pool.Exec(ctx, pgreceipts.ViewSchema+`CREATE TABLE applied (view text, amount bigint)`); err != nil {
		t.Fatal(err)
	}
	common := start(original, pool, "unused", "v1").put(t, 1)

	restore := s.Backup(t)
	branch := func() (urdr.Cell, string) {
		t.Helper()
		copied, epoch := restore(), recovery.NewEpoch()
		isolateAndResume(t, copied, epoch)
		return opened(copied), epoch
	}
	leftCell, leftEpoch := branch()
	rightCell, rightEpoch := branch()
	source := leftCell.PositionInfo().GetSource()
	if other := rightCell.PositionInfo().GetSource(); other != source {
		t.Fatalf("the copies have the sources %q and %q", source, other)
	}

	left, right := start(leftCell, pool, "list", "v1"), start(rightCell, pool, "list", "v1")
	leftToken, rightToken := left.put(t, 10), right.put(t, 200)
	leftEvent, rightEvent := lastEvent(t, leftCell), lastEvent(t, rightCell)
	a, b := position(t, leftEvent), position(t, rightEvent)
	if leftEvent.GetVersion() != 2 || rightEvent.GetVersion() != 2 || a.Epoch != leftEpoch || b.Epoch != rightEpoch || a.Shard != b.Shard {
		t.Fatalf("the branches have %v and %v", leftEvent, rightEvent)
	}
	if (a.Key == b.Key) != sameKeys {
		t.Fatalf("the events are at the keys %q and %q; want the same: %v", a.Key, b.Key, sameKeys)
	}

	// The first one to register has the database.
	left.run(t)
	left.wantList(t, leftToken, 1, 10)
	right.wantClosed(t, "the other branch", rightToken)
	start(rightCell, pool, "list", "v2").wantClosed(t, "another generation in the other branch", rightToken)
	for what, c := range map[string]struct {
		p     *process
		token string
	}{
		"a token of the other branch":     {left, rightToken},
		"a token of before the restore":   {left, common},
		"a token asked in the other Cell": {right, leftToken},
	} {
		if status, err := c.p.view.Applied(ctx, c.token); status != urdr.AppliedUnknown || !urdr.BeforeRestore(err) {
			t.Errorf("%s: Applied = %v, %v", what, status, err)
		}
	}

	// Evidence of one event says nothing about the other, although only the
	// epoch in which they were committed tells them apart.
	views := pgreceipts.NewViews(pool)
	undone := errors.New("undone")
	if err := views.Transact(ctx, func(tx pgx.Tx) error {
		own := urdr.ViewGeneration{View: "list", Name: "v1", Source: source}
		e, err := views.Evidence(ctx, tx, own, []string{leftEvent.GetPosition(), rightEvent.GetPosition()})
		if err != nil {
			return err
		}
		if len(e.Results) != 1 || e.Results[leftEvent.GetPosition()] != urdr.ViewApplied {
			t.Errorf("the evidence is %v; want the event of the left branch alone", e.Results)
		}
		fresh, err := views.Claim(ctx, tx, e.Generation, []string{leftEvent.GetPosition(), rightEvent.GetPosition()})
		if err != nil {
			return err
		}
		if !slices.Equal(fresh, []string{rightEvent.GetPosition()}) {
			t.Errorf("Claim took %q for new; want the event of the right branch alone", fresh)
		}
		return undone
	}); !errors.Is(err, undone) {
		t.Fatal(err)
	}

	// The operator gives the database to the other branch, whose View starts
	// with other tables. The first branch stays closed, its worker too.
	if err := views.SetEpoch(ctx, source, rightEpoch); err != nil {
		t.Fatal(err)
	}
	left.wantClosed(t, "the branch that was given up", leftToken)
	left.put(t, 20)
	right.wantClosed(t, "the generation of the other branch", rightToken)
	again := start(rightCell, pool, "list-2", "v1")
	again.run(t)
	again.wantList(t, rightToken, 1, 200)
	again.wantList(t, "", 1, 200)
	for deadline := time.Now().Add(20 * time.Second); !urdr.BeforeRestore(left.view.Err()); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the worker of the branch that was given up has the failure %v", left.view.Err())
		}
	}
	left.wantClosed(t, "the branch that was given up", leftToken)
	if got, err := applied(ctx, pool, "list"); err != nil || !slices.Equal(got, []int64{1, 10}) {
		t.Errorf("the closed tables hold %v, %v", got, err)
	}
}

func position(t *testing.T, r *urdrv1.ClusterRecord) store.Position {
	t.Helper()
	p, err := store.ParsePosition(r.GetPosition())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func lastEvent(t *testing.T, c urdr.Cell) *urdrv1.ClusterRecord {
	t.Helper()
	res, err := c.ReadLatest(t.Context(), urdrv1.ReadLatestRequest_builder{Limit: 1}.Build())
	if err != nil || len(res.GetRecords()) != 1 {
		t.Fatal(res, err)
	}
	return res.GetRecords()[0]
}

func isolateAndResume(t *testing.T, s celltest.Storage, epoch string) {
	t.Helper()
	reconcileAndResume(t, s, epoch, nil)
}

func reconcileAndResume(t *testing.T, s celltest.Storage, epoch string, ledger recovery.ErasureLedger) {
	t.Helper()
	r, err := s.Recover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := r.Isolate(t.Context(), epoch); err != nil {
		t.Fatal(err)
	}
	if ledger != nil {
		if err := r.Reconcile(t.Context(), ledger); err != nil {
			t.Fatal(err)
		}
	}
	report, err := r.Inspect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a := recovery.Approval{Epoch: epoch, Digest: report.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
	for _, q := range report.Questions {
		a.Evidence[q] = "nothing was lost"
	}
	if err := r.Resume(t.Context(), a); err != nil {
		t.Fatal(err)
	}
}
