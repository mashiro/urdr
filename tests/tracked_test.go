package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	pgreceipts "github.com/mashiro/urdr/receipts/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// books is an application's own database, always another one than the Cell's.
// Adding to a total shows an update that commits twice.
type books struct {
	*pgreceipts.Views
	pool *pgxpool.Pool
}

const ledgerTables = `
	CREATE TABLE ledger_v1 (account text PRIMARY KEY, total bigint NOT NULL);
	CREATE TABLE ledger_v2 (account text PRIMARY KEY, total bigint NOT NULL);`

func newBooks(t *testing.T) *books {
	t.Helper()
	pool := postgrestest.Pool(t)
	b := &books{pgreceipts.NewViews(pool), pool}
	b.exec(t, pgreceipts.ViewSchema+ledgerTables)
	return b
}

func (b *books) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := b.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func (b *books) total(t *testing.T, table, account string) (total int64) {
	t.Helper()
	if err := b.pool.QueryRow(t.Context(), `SELECT coalesce(sum(total), 0) FROM ledger_`+table+` WHERE account = $1`, account).Scan(&total); err != nil {
		t.Fatal(err)
	}
	return total
}

type (
	accountEnvelope = urdr.Envelope[*testv1.AccountEvent]
	ledgerQuery     = urdr.AppliedHandler[*testv1.ListLedgerRequest, *testv1.ListLedgerResponse]
)

// applyTo adds the balances of the events to the table of a generation.
func applyTo(generation string) func(context.Context, pgx.Tx, []accountEnvelope) error {
	return func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
		totals := map[string]int64{}
		for _, e := range batch {
			totals[e.ID] += e.Event.GetDeposited().GetAmount() - e.Event.GetWithdrawn().GetAmount() + e.Event.GetMoneyIn().GetCents()
		}
		// Shards can apply batches with the same accounts, so keep one order.
		accounts := make([]string, 0, len(totals))
		for id := range totals {
			accounts = append(accounts, id)
		}
		slices.Sort(accounts)
		for _, id := range accounts {
			if _, err := tx.Exec(ctx, `INSERT INTO ledger_`+generation+` AS l VALUES ($1, $2)
				ON CONFLICT (account) DO UPDATE SET total = l.total + excluded.total`, id, totals[id]); err != nil {
				return err
			}
		}
		return nil
	}
}

func readFrom(generation string) func(context.Context, pgx.Tx, *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
	return func(ctx context.Context, tx pgx.Tx, q *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
		rows, err := tx.Query(ctx, `SELECT total FROM ledger_`+generation+` WHERE account = $1`, q.GetAccountId())
		if err != nil {
			return nil, err
		}
		amounts, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		return testv1.ListLedgerResponse_builder{Amounts: amounts}.Build(), err
	}
}

// movements are the events the ledger applies. Opening an account is none.
func movements() []urdr.ProjectOption[*testv1.AccountEvent] {
	return []urdr.ProjectOption[*testv1.AccountEvent]{
		urdr.WithCase((*testv1.AccountEvent).GetDeposited), urdr.WithCase((*testv1.AccountEvent).GetWithdrawn),
	}
}

// trackedProcess is one process that runs a generation of the ledger View.
type trackedProcess struct {
	*fixture
	books *books
	view  *urdr.TrackedView[pgx.Tx]
	query ledgerQuery
	many  *urdr.Command[Account, *testv1.EmptyEventRequest]
}

type applyFunc = func(context.Context, pgx.Tx, []accountEnvelope) error

// process starts nothing. A nil apply is the ledger's own.
func process(b *books, cell urdr.Cell, generation string, apply applyFunc, opts ...urdr.GroupOption) *trackedProcess {
	return processOn(b, b, cell, "ledger", generation, apply, opts...)
}

// processOn is process with another View name and with its own access to the
// evidence in b.
func processOn(b *books, db urdr.ViewStore[pgx.Tx], cell urdr.Cell, name, generation string, apply applyFunc, opts ...urdr.GroupOption) *trackedProcess {
	f := newFixtureFor(nil, func() urdr.Cell { return cell })
	if apply == nil {
		apply = applyTo(generation)
	}
	view := urdr.NewTrackedView(f.app, name, generation, db, opts...)
	urdr.ProjectBatch(view, f.accounts, apply, movements()...)
	return &trackedProcess{
		fixture: f, books: b, view: view,
		query: urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom(generation)),
		// Opens the account between two deposits.
		many: urdr.NewCommand(f.accounts, (*testv1.EmptyEventRequest).GetAccountId, func(Account, context.Context, *testv1.EmptyEventRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(depositedEvent(1), openedEvent("a"), depositedEvent(20), openedEvent("b"), depositedEvent(300)), nil
		}),
	}
}

func depositedEvent(n int64) *testv1.AccountEvent {
	return testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: n}.Build()}.Build()
}

func openedEvent(email string) *testv1.AccountEvent {
	return testv1.AccountEvent_builder{Opened: testv1.Opened_builder{Email: email}.Build()}.Build()
}

func (p *trackedProcess) migrated(t *testing.T) *trackedProcess {
	t.Helper()
	if err := p.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *trackedProcess) put(t *testing.T, id string, amount int64) string {
	t.Helper()
	out, err := p.deposit.Execute(t.Context(), depositReq(id, amount))
	if err != nil {
		t.Fatal(err)
	}
	return out.Token
}

func (p *trackedProcess) wantStatus(t *testing.T, token string, want urdr.AppliedStatus) {
	t.Helper()
	got, err := p.view.Applied(t.Context(), token)
	if err != nil || got != want {
		t.Errorf("Applied = %v, %v; want %v", got, err, want)
	}
}

// waitForAck waits for the Cell's checkpoint before a test removes evidence.
// A successful query alone only proves that the projection committed.
func (p *trackedProcess) waitForAck(t *testing.T, token string) {
	t.Helper()
	if err := p.view.Await(awaitCtx(t), token); err != nil {
		t.Fatal(err)
	}
}

func (p *trackedProcess) list(ctx context.Context, account, token string) ([]int64, error) {
	out, err := p.query(ctx, testv1.ListLedgerRequest_builder{AccountId: account, After: token}.Build())
	return out.GetAmounts(), err
}

func (p *trackedProcess) wantList(t *testing.T, account, token string, want ...int64) {
	t.Helper()
	got, err := p.list(awaitCtx(t), account, token)
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("the ledger of %s = %v, %v; want %v", account, got, err, want)
	}
}

// wantRefused checks both ways to learn the same status.
func (p *trackedProcess) wantRefused(t *testing.T, token string, want urdr.AppliedStatus, code connect.Code) {
	t.Helper()
	p.wantStatus(t, token, want)
	_, err := p.list(awaitCtx(t), "1", token)
	if urdr.AppliedStatusOf(err) != want || connect.CodeOf(err) != code {
		t.Errorf("the query answered %v; want %v with code %v", err, want, code)
	}
}

// overBoth runs a test on a Cell in the process and on one behind HTTP.
func overBoth(t *testing.T, test func(t *testing.T, cell urdr.Cell)) {
	for _, over := range []string{"direct", "http"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			_, open := testStore(t)
			cell := open()
			if err := cell.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if over == "http" {
				srv := httptest.NewServer(cluster.Handler(cell))
				t.Cleanup(srv.Close)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				cell = remote
			}
			test(t, cell)
		})
	}
}

func TestAppliedTellsWhatBecameOfACommand(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		b := newBooks(t)
		p := process(b, cell, "v1", nil).migrated(t)
		urdr.OnErase(p.view, p.accounts, eraseFrom)
		noop := urdr.NewCommand(p.accounts, (*testv1.NoopRequest).GetAccountId,
			func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil })
		transfer := newTransfer(p.fixture)

		first := p.put(t, "1", 7)
		p.wantStatus(t, first, urdr.AppliedWaiting)
		p.wantList(t, "1", "")
		answered := make(chan []int64, 1)
		go func() {
			got, err := p.list(ctx, "1", first)
			if err != nil {
				t.Error("the waiting query:", err)
			}
			answered <- got
		}()
		urdrtest.Run(t, p.app)
		if got := <-answered; !slices.Equal(got, []int64{7}) {
			t.Errorf("the waiting query read %v, want 7", got)
		}
		p.wantStatus(t, first, urdr.AppliedAll)

		moved, err := transfer.Execute(ctx, transferReq("1", "2", 5))
		if err != nil {
			t.Fatal(err)
		}
		p.wantList(t, "2", moved.Token, 5)
		p.wantList(t, "1", moved.Token, 2)
		p.wantStatus(t, moved.Token, urdr.AppliedAll)

		out, err := p.open.Execute(ctx, openReq("3", "a@example.com"))
		if err != nil {
			t.Fatal(err)
		}
		p.wantRefused(t, out.Token, urdr.AppliedNoTargets, connect.CodeFailedPrecondition)
		empty, err := noop.Execute(ctx, testv1.NoopRequest_builder{AccountId: "1"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		p.wantRefused(t, empty.Token, urdr.AppliedNoWrites, connect.CodeFailedPrecondition)
		_, err = p.view.Applied(ctx, first+"x")
		wantCode(t, err, connect.CodeInvalidArgument)
		_, err = p.view.Applied(ctx, "")
		wantCode(t, err, connect.CodeInvalidArgument)
		_, err = p.list(ctx, "1", first+"x")
		wantCode(t, err, connect.CodeInvalidArgument)

		// The evidence of the other events stays, and proves nothing about this one.
		more := p.put(t, "1", 1)
		p.wantList(t, "1", more, 3)
		p.waitForAck(t, first)
		b.exec(t, `DELETE FROM urdr_view_results WHERE position = $1`, endOf(t, first))
		p.wantRefused(t, first, urdr.AppliedLost, connect.CodeDataLoss)
		p.wantStatus(t, more, urdr.AppliedAll)

		urdrtest.Settle(t, p.app)
		// Deleting it in the Cell alone would leave it in the ledger.
		wantCode(t, p.accounts.Delete(ctx, "2"), connect.CodeFailedPrecondition)
		op, err := ops.BeginErasure(ctx, p.accounts, "2", "forget")
		if err != nil {
			t.Fatal(err)
		}
		if err := op.Complete(ctx); err != nil {
			t.Fatal(err)
		}
		p.wantRefused(t, moved.Token, urdr.AppliedDeleted, connect.CodeFailedPrecondition)
		if err := p.view.Err(); err != nil {
			t.Error(err)
		}
	})
}

// shortPages answers with a few events at a time.
type shortPages struct {
	urdr.Cell
	drop atomic.Uint64
}

func (c *shortPages) ReadStreamPage(ctx context.Context, r *urdrv1.ReadStreamPageRequest) (*urdrv1.ReadStreamPageResponse, error) {
	r.SetLimit(2)
	page, err := c.Cell.ReadStreamPage(ctx, r)
	if err == nil {
		page.SetRecords(slices.DeleteFunc(page.GetRecords(), func(r *urdrv1.ClusterRecord) bool { return r.GetVersion() == c.drop.Load() }))
	}
	return page, err
}

func TestAppliedNeedsEveryEventOfTheRange(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		b := newBooks(t)
		pages := &shortPages{Cell: cell}
		p := process(b, pages, "v1", nil).migrated(t)
		p.put(t, "1", 4000)
		out, err := p.many.Execute(t.Context(), testv1.EmptyEventRequest_builder{AccountId: "1"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		urdrtest.Run(t, p.app)
		p.wantList(t, "1", out.Token, 4321)
		p.waitForAck(t, out.Token)
		history, err := p.accounts.History(t.Context(), "1", 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		for i, e := range history.Events {
			// The last event has evidence each time but one.
			b.exec(t, `DELETE FROM urdr_view_results WHERE position = $1`, e.Position)
			want := urdr.AppliedLost
			if e.Event.HasOpened() {
				want = urdr.AppliedAll
			}
			p.wantStatus(t, out.Token, want)
			if i%2 == 0 {
				b.exec(t, `INSERT INTO urdr_view_results SELECT view, id, $1, 'applied' FROM urdr_view_generations`, e.Position)
			}
		}
		p.wantStatus(t, out.Token, urdr.AppliedAll)
		// The Cell lost an event, so nobody can tell whether the View needs it.
		pages.drop.Store(3)
		p.wantRefused(t, out.Token, urdr.AppliedLost, connect.CodeDataLoss)
	})
}

// Both streams of a command count, whichever of them the View applies first.
func TestAppliedNeedsBothStreams(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		bad func(*testv1.AccountEvent) bool
		// The other stream goes on.
		other string
		total int64
	}{
		"the first waits":  {(*testv1.AccountEvent).HasWithdrawn, "2", 4},
		"the second waits": {func(e *testv1.AccountEvent) bool { return e.GetDeposited().GetAmount() == 4 }, "1", 6},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, open := testStore(t)
			b := newBooks(t)
			var broken atomic.Bool
			broken.Store(true)
			p := process(b, open(), "v1", func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
				if broken.Load() && slices.ContainsFunc(batch, func(e accountEnvelope) bool { return c.bad(e.Event) }) {
					return errors.New("broken")
				}
				return applyTo("v1")(ctx, tx, batch)
			}, urdr.WithMaxBackoff(50*time.Millisecond)).migrated(t)
			p.put(t, "1", 10)
			moved, err := newTransfer(p.fixture).Execute(t.Context(), transferReq("1", "2", 4))
			if err != nil {
				t.Fatal(err)
			}
			urdrtest.Run(t, p.app)
			wantFailure(t, p.view)
			eventually(t, "the other stream goes on", func() bool { return b.total(t, "v1", c.other) == c.total })
			p.wantStatus(t, moved.Token, urdr.AppliedWaiting)
			broken.Store(false)
			p.wantList(t, "1", moved.Token, 6)
			p.wantStatus(t, moved.Token, urdr.AppliedAll)
			p.waitForAck(t, moved.Token)
			b.exec(t, `CREATE TABLE kept AS TABLE urdr_view_results`)
			for _, account := range []string{"1", "2"} {
				history, err := p.accounts.History(t.Context(), account, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				b.exec(t, `DELETE FROM urdr_view_results WHERE position = $1`, history.Events[len(history.Events)-1].Position)
				p.wantStatus(t, moved.Token, urdr.AppliedLost)
				b.exec(t, `INSERT INTO urdr_view_results TABLE kept ON CONFLICT DO NOTHING`)
			}
		})
	}
}

func TestAnOmittedUpdateNeverCommits(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	token := p.put(t, "1", 7)
	pos := endOf(t, token)
	ctx := t.Context()
	if err := b.Transact(ctx, func(tx pgx.Tx) error {
		e, err := b.Evidence(ctx, tx, urdr.ViewGeneration{View: "ledger", Name: "v1"}, nil)
		if err != nil {
			return err
		}
		_, err = b.Omit(ctx, tx, e.Generation, pos)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	p.wantRefused(t, token, urdr.AppliedOmitted, connect.CodeFailedPrecondition)
	urdrtest.Run(t, p.app)
	if err := p.view.Await(awaitCtx(t), token); err != nil {
		t.Fatal(err)
	}
	p.wantRefused(t, token, urdr.AppliedOmitted, connect.CodeFailedPrecondition)
	p.wantList(t, "1", "")
}

func TestAppliedOutOfRange(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil, urdr.WithStart(urdr.FromNow()))
	if err := p.cell.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := p.put(t, "1", 7)
	p.migrated(t)
	urdrtest.Run(t, p.app)
	p.wantRefused(t, before, urdr.AppliedOutOfRange, connect.CodeOutOfRange)
	p.wantList(t, "1", p.put(t, "1", 5), 5)
}

func TestAFailedProjectionLeavesNothing(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	var broken atomic.Bool
	broken.Store(true)
	p := process(b, open(), "v1", func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
		if err := applyTo("v1")(ctx, tx, batch); err != nil {
			return err
		}
		if broken.Load() && slices.ContainsFunc(batch, func(e accountEnvelope) bool { return e.ID == "bad" }) {
			return urdr.Skip(errors.New("a View cannot skip"))
		}
		return nil
	}, urdr.WithMaxBackoff(50*time.Millisecond)).migrated(t)
	bad, good := p.put(t, "bad", 7), p.put(t, "good", 5)
	later := p.put(t, "bad", 1)
	urdrtest.Run(t, p.app)
	p.wantList(t, "good", good, 5)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if _, err := p.list(ctx, "bad", bad); connect.CodeOf(err) != connect.CodeDeadlineExceeded {
		t.Error("the query answered without the evidence:", err)
	}
	p.wantStatus(t, bad, urdr.AppliedWaiting)
	p.wantStatus(t, later, urdr.AppliedWaiting)
	if b.total(t, "v1", "bad") != 0 {
		t.Error("a failed update left its rows")
	}
	if p.view.Err() == nil {
		t.Error("the View hides its failure")
	}
	// Giving up on an event in the Cell alone would leave no result.
	_, err := p.cell.SkipFailure(t.Context(), urdrv1.SkipFailureRequest_builder{Subscriber: "ledger@v1", Position: endOf(t, bad), Actor: "operator"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	broken.Store(false)
	p.wantList(t, "bad", later, 8)
	p.wantStatus(t, bad, urdr.AppliedAll)
}

// lostAcks forwards the first acknowledgements only when told to, and never
// tells the worker.
type lostAcks struct {
	urdr.Cell
	left    atomic.Int64
	forward bool
}

func (c *lostAcks) Ack(ctx context.Context, r *urdrv1.AckRequest) (*urdrv1.AckResponse, error) {
	if c.left.Add(-1) < 0 {
		return c.Cell.Ack(ctx, r)
	}
	if c.forward {
		if _, err := c.Cell.Ack(ctx, r); err != nil {
			return nil, err
		}
	}
	return nil, connect.NewError(connect.CodeUnavailable, "the answer was lost")
}

func TestRedeliveryAppliesOnce(t *testing.T) {
	t.Parallel()
	for _, forward := range []bool{false, true} {
		t.Run(fmt.Sprint("acknowledged=", forward), func(t *testing.T) {
			t.Parallel()
			overBoth(t, func(t *testing.T, cell urdr.Cell) {
				ctx := awaitCtx(t)
				b := newBooks(t)
				lossy := &lostAcks{Cell: cell, forward: forward}
				lossy.left.Store(1)
				var batches atomic.Int64
				apply := func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
					batches.Add(1)
					return applyTo("v1")(ctx, tx, batch)
				}
				p := process(b, lossy, "v1", apply).migrated(t)
				token := p.put(t, "1", 7)
				stop := run(t, p.app)
				// The evidence is enough. It does not take an acknowledgement.
				for {
					s, err := p.view.Applied(ctx, token)
					if err != nil {
						t.Fatal(err)
					}
					if s == urdr.AppliedAll && lossy.left.Load() <= 0 {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				stop()
				// Another process gets the same event together with later ones.
				next := process(b, cell, "v1", apply).migrated(t)
				last := next.put(t, "1", 1)
				for range 5 {
					last = next.put(t, "1", 1)
				}
				urdrtest.Run(t, next.app)
				next.wantList(t, "1", last, 13)
				urdrtest.Settle(t, next.app)
				if got := b.total(t, "v1", "1"); got != 13 {
					t.Errorf("total = %d, want 13", got)
				}
				next.wantStatus(t, token, urdr.AppliedAll)
			})
		})
	}
}

// outage refuses connections to the application's database until it ends.
func (b *books) outage(t *testing.T, admin *pgxpool.Pool) (end func()) {
	t.Helper()
	name := pgx.Identifier{b.pool.Config().ConnConfig.Database}.Sanitize()
	allow := func(yes bool) {
		if _, err := admin.Exec(context.Background(), fmt.Sprintf(`ALTER DATABASE %s ALLOW_CONNECTIONS %t`, name, yes)); err != nil {
			t.Fatal(err)
		}
	}
	allow(false)
	t.Cleanup(func() { allow(true) })
	if _, err := admin.Exec(t.Context(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1`, b.pool.Config().ConnConfig.Database); err != nil {
		t.Fatal(err)
	}
	return func() { allow(true) }
}

func TestTheApplicationsDatabaseRestarts(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	admin, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", nil, urdr.WithMaxBackoff(50*time.Millisecond)).migrated(t)
	other := urdr.NewView(p.app, "others")
	urdr.Observe(other, p.accounts, func(context.Context, accountDelivery) error { return nil })
	if err := p.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	stop := run(t, p.app)
	first := p.put(t, "1", 7)
	p.wantList(t, "1", first, 7)

	end := b.outage(t, admin)
	second := p.put(t, "1", 5)
	if err := other.Await(ctx, second); err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{first, second} {
		// No answer is not a loss.
		status, err := p.view.Applied(ctx, token)
		if status != urdr.AppliedUnknown || connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("during the outage: %v, %v", status, err)
		}
		_, err = p.list(ctx, "1", token)
		wantCode(t, err, connect.CodeUnavailable)
	}
	stop()
	// A process that starts now runs what does not need that database.
	next := process(b, open(), "v1", nil)
	beside := urdr.NewView(next.app, "beside")
	urdr.Observe(beside, next.accounts, func(context.Context, accountDelivery) error { return nil })
	urdrtest.Run(t, next.app)
	if err := beside.Await(ctx, second); err != nil {
		t.Fatal(err)
	}
	wantFailure(t, next.view)
	if err := beside.Err(); err != nil {
		t.Error("another group shows the failure:", err)
	}
	end()
	next.wantList(t, "1", second, 12)
	if err := next.view.Err(); err != nil {
		t.Error("the View still shows a failure:", err)
	}
}

// The code tells a client whether asking again can help. A code that the
// application chose stays, whatever became of the connection.
func TestAFailedReadSaysWhy(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", nil).migrated(t)
	type read = func(context.Context, pgx.Tx) error
	lost := func(ctx context.Context, tx pgx.Tx) error {
		if _, err := b.pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, tx.Conn().PgConn().PID()); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `SELECT 1`)
		return err
	}
	mistake := func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT 1 / 0`)
		return err
	}
	// Its canceled statement closes the connection too.
	late := func(ctx context.Context, tx pgx.Tx) error {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		_, err := tx.Exec(ctx, `SELECT pg_sleep(30)`)
		return err
	}
	paged := func(fetch read) read {
		return func(ctx context.Context, tx pgx.Tx) error {
			_, err := urdr.Paginate(ctx, "", 0, func(ctx context.Context, _ *string, _ int) ([]string, error) {
				return nil, fetch(ctx, tx)
			}, func(s string) string { return s })
			return err
		}
	}
	chosen := func(code connect.Code, inner read) read {
		return func(ctx context.Context, tx pgx.Tx) error {
			return fmt.Errorf("reading: %w", connect.NewError(code, "chosen").WithCause(inner(ctx, tx)))
		}
	}
	for name, c := range map[string]struct {
		read read
		want connect.Code
	}{
		"the connection breaks":                 {lost, connect.CodeUnavailable},
		"the connection breaks in a page":       {paged(lost), connect.CodeUnavailable},
		"a mistake":                             {mistake, connect.CodeInternal},
		"a mistake in a page":                   {paged(mistake), connect.CodeInternal},
		"its own deadline":                      {late, connect.CodeDeadlineExceeded},
		"its own deadline in a page":            {paged(late), connect.CodeDeadlineExceeded},
		"a chosen code":                         {chosen(connect.CodeNotFound, mistake), connect.CodeNotFound},
		"a chosen code without the connection":  {chosen(connect.CodeNotFound, lost), connect.CodeNotFound},
		"a chosen Internal":                     {chosen(connect.CodeInternal, lost), connect.CodeInternal},
		"a chosen Internal in a page":           {paged(chosen(connect.CodeInternal, lost)), connect.CodeInternal},
		"a chosen Internal for a failed page":   {chosen(connect.CodeInternal, paged(lost)), connect.CodeInternal},
		"a chosen Unavailable for its own rows": {chosen(connect.CodeUnavailable, mistake), connect.CodeUnavailable},
	} {
		query := urdr.AppliedQuery(p.view, (*testv1.ListLedgerRequest).GetAfter, func(ctx context.Context, tx pgx.Tx, _ *testv1.ListLedgerRequest) (*testv1.ListLedgerResponse, error) {
			return nil, c.read(ctx, tx)
		})
		_, err := query(t.Context(), &testv1.ListLedgerRequest{})
		if connect.CodeOf(err) != c.want {
			t.Errorf("%s: %v, want the code %v", name, err, c.want)
		}
		if strings.Contains(name, "chosen") && !strings.Contains(err.Error(), "chosen") {
			t.Errorf("%s: the application's message is gone: %v", name, err)
		}
	}
}

// Nothing is being retried once Run has ended.
func TestAStoppedStartLeavesNoFailure(t *testing.T) {
	t.Parallel()
	admin, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", nil).migrated(t)
	end := b.outage(t, admin)
	stop := run(t, p.app)
	wantFailure(t, p.view)
	stop()
	if err := p.view.Err(); err != nil {
		t.Error("after Run:", err)
	}
	end()
	if err := p.migrated(t).view.Err(); err != nil {
		t.Error("after Migrate:", err)
	}
}

// wantFailure waits until the View reports one.
func wantFailure(t *testing.T, view interface{ Err() error }) {
	t.Helper()
	ctx := awaitCtx(t)
	for view.Err() == nil {
		if ctx.Err() != nil {
			t.Fatal("the View reports no failure")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// wantWaitForRelease checks that an operator sees one stream of the group wait for a
// later release, and for which event. It is no failure of this process.
func wantWaitForRelease(t *testing.T, app *urdr.App, group ops.Group, event string) {
	t.Helper()
	var parked []ops.Parked
	eventually(t, "a stream of the group waits", func() bool {
		var err error
		if parked, _, err = ops.ListParked(t.Context(), group, "", 10); err != nil {
			t.Fatal(err)
		}
		return len(parked) > 0
	})
	if p := parked[0]; len(parked) != 1 || !p.Waiting || p.Failures != 0 || p.Since.IsZero() || !strings.Contains(p.Error, event) || !strings.Contains(p.Error, "upgrade the processes") {
		t.Errorf("the parked streams are %+v, want one that waits for a release with %q", parked, event)
	}
	status, err := ops.ReadStatus(t.Context(), app)
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Groups) != 1 || status.Groups[0].Waiting != 1 || status.Groups[0].WaitingSince.IsZero() || status.Groups[0].Behind == 0 {
		t.Errorf("the status is %+v, want one stream that waits", status.Groups)
	}
}

// heldViewAck lets a test remove the evidence before the Cell records progress.
type heldViewAck struct {
	urdr.Cell
	release <-chan struct{}
}

func (c heldViewAck) Ack(ctx context.Context, r *urdrv1.AckRequest) (*urdrv1.AckResponse, error) {
	select {
	case <-c.release:
		return c.Cell.Ack(ctx, r)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestALostApplicationDatabaseIsNoticed(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	release := make(chan struct{})
	p := process(b, heldViewAck{open(), release}, "v1", nil).migrated(t)
	stop := run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)
	b.exec(t, `TRUNCATE urdr_views, urdr_view_generations, urdr_view_results, ledger_v1`)
	p.wantStatus(t, token, urdr.AppliedWaiting)
	close(release)
	p.waitForAck(t, token)
	p.wantStatus(t, token, urdr.AppliedLost)
	// A running worker does not start the tables again in the middle.
	later := p.put(t, "1", 5)
	wantFailure(t, p.view)
	p.wantStatus(t, later, urdr.AppliedWaiting)
	stop()

	next := process(b, open(), "v1", nil)
	err := next.app.Migrate(t.Context())
	wantCode(t, err, connect.CodeFailedPrecondition)
	urdrtest.Run(t, next.app)
	wantFailure(t, next.view)
	if got := b.total(t, "v1", "1"); got != 0 {
		t.Errorf("the View went on in empty tables: total %d", got)
	}
	next.wantStatus(t, token, urdr.AppliedLost)
	for _, after := range []string{"", token, later} {
		next.wantNotPublic(t, after)
	}
}

// wantNotPublic checks that the query answers at once that it has no public
// generation to read.
func (p *trackedProcess) wantNotPublic(t *testing.T, token string) {
	t.Helper()
	got, err := p.list(awaitCtx(t), "1", token)
	if urdr.AppliedStatusOf(err) != urdr.AppliedNotPublic || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("the query answered %v, %v; want that no generation is public", got, err)
	}
}

// rebuild makes the generation public in place of one that is lost.
func (p *trackedProcess) rebuild(t *testing.T) {
	t.Helper()
	op, err := ops.BeginRebuild(t.Context(), p.view, "rebuild")
	if err != nil {
		t.Fatal(err)
	}
	if err := op.Complete(awaitCtx(t), func(context.Context, pgx.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

// Only a generation that the Cell accepted can become the public one. So the
// restart of an old release does not take the place of the rebuilt one.
func TestARebuiltGenerationReplacesALostOne(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		b := newBooks(t)
		p := process(b, cell, "v1", nil).migrated(t)
		stop := run(t, p.app)
		token := p.put(t, "1", 7)
		p.wantList(t, "1", token, 7)
		b.exec(t, `TRUNCATE urdr_views, urdr_view_generations, urdr_view_results, ledger_v1`)
		p.wantNotPublic(t, "")
		// Registering again does not lead the running workers into the new tables.
		wantCode(t, p.app.Migrate(t.Context()), connect.CodeFailedPrecondition)
		p.put(t, "1", 5)
		wantFailure(t, p.view)
		if got := b.total(t, "v1", "1"); got != 0 {
			t.Errorf("the View went on in empty tables: total %d", got)
		}
		stop()

		restarted := process(b, cell, "v1", nil)
		urdrtest.Run(t, restarted.app)
		wantFailure(t, restarted.view)
		restarted.wantNotPublic(t, "")
		restarted.wantNotPublic(t, token)

		next := process(b, cell, "v2", nil).migrated(t)
		urdrtest.Run(t, next.app)
		next.wantNotPublic(t, token) // It can still be empty.
		next.rebuild(t)
		next.wantList(t, "1", token, 12)
		next.wantStatus(t, token, urdr.AppliedAll)
		restarted.wantNotPublic(t, next.put(t, "1", 1))
	})
}

// The release that rebuilds a lost View leaves the lost generation out. While it
// is registered, Migrate fails, whichever of the two comes first.
func TestTheLostGenerationHoldsBackItsRelease(t *testing.T) {
	t.Parallel()
	for _, order := range [][]string{{"v1", "v2"}, {"v2", "v1"}} {
		t.Run(strings.Join(order, " before "), func(t *testing.T) {
			t.Parallel()
			_, open := testStore(t)
			b := newBooks(t)
			cell := open()
			old := process(b, cell, "v1", nil).migrated(t)
			stop := run(t, old.app)
			token := old.put(t, "1", 7)
			old.wantList(t, "1", token, 7)
			stop()
			b.exec(t, `TRUNCATE urdr_views, urdr_view_generations, urdr_view_results, ledger_v1`)

			f := newFixtureFor(nil, func() urdr.Cell { return cell })
			for _, generation := range order {
				urdr.ProjectBatch(urdr.NewTrackedView(f.app, "ledger", generation, b), f.accounts, applyTo(generation), movements()...)
			}
			err := f.app.Migrate(t.Context())
			wantCode(t, err, connect.CodeFailedPrecondition)
			if !strings.Contains(err.Error(), "ledger@v1") {
				t.Error("the refusal does not name the generation:", err)
			}

			next := process(b, cell, "v2", nil).migrated(t)
			urdrtest.Run(t, next.app)
			next.rebuild(t)
			next.wantList(t, "1", token, 7)
		})
	}
}

// lostStart starts subscribers but hides the first answers.
type lostStart struct {
	urdr.Cell
	left atomic.Int64
	fail func()
}

func (c *lostStart) StartSubscriber(ctx context.Context, r *urdrv1.StartSubscriberRequest) (*urdrv1.StartSubscriberResponse, error) {
	out, err := c.Cell.StartSubscriber(ctx, r)
	if err == nil && c.left.Add(-1) >= 0 {
		if c.fail == nil {
			return nil, connect.NewError(connect.CodeUnavailable, "the answer was lost")
		}
		c.fail()
	}
	return out, err
}

func TestARegistrationGoesOnWhereItStopped(t *testing.T) {
	t.Parallel()
	admin, open := testStore(t)
	cell := open()
	t.Run("the Cell's answer is lost", func(t *testing.T) {
		b := newBooks(t)
		lossy := &lostStart{Cell: cell}
		lossy.left.Store(1)
		p := process(b, lossy, "v1", nil)
		wantCode(t, p.app.Migrate(t.Context()), connect.CodeUnavailable)
		p.wantNotPublic(t, "")
		p.migrated(t).migrated(t)
		p.wantList(t, "1", "")
	})
	t.Run("the application's database goes away", func(t *testing.T) {
		b := newBooks(t)
		var end func()
		lossy := &lostStart{Cell: cell, fail: func() { end = b.outage(t, admin) }}
		lossy.left.Store(1)
		f := newFixtureFor(nil, func() urdr.Cell { return lossy })
		view := urdr.NewTrackedView(f.app, "statements", "v1", b)
		urdr.ProjectBatch(view, f.accounts, applyTo("v1"), movements()...)
		if err := f.app.Migrate(t.Context()); err == nil {
			t.Fatal("registered a generation that nobody can read")
		}
		end()
		if err := f.app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		query := urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v1"))
		if _, err := query(t.Context(), testv1.ListLedgerRequest_builder{AccountId: "1"}.Build()); err != nil {
			t.Error("the generation did not become public:", err)
		}
	})
}

// A public generation without its record has lost its evidence.
func TestTheQueryNeedsARegisteredGeneration(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", nil).migrated(t)
	urdrtest.Run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)
	b.exec(t, `CREATE TABLE kept AS TABLE urdr_views`)
	b.exec(t, `DELETE FROM urdr_views`)
	p.wantNotPublic(t, "")
	p.wantNotPublic(t, token)
	b.exec(t, `INSERT INTO urdr_views TABLE kept`)
	p.wantList(t, "1", "", 7)
	b.exec(t, `DELETE FROM urdr_view_generations`)
	p.wantNotPublic(t, "")
	p.wantNotPublic(t, token)

	// Another store may keep the name alone.
	named := &namedOnly{books: b}
	f := newFixtureFor(nil, func() urdr.Cell { return p.cell })
	view := urdr.NewTrackedView(f.app, "ledger", "v1", named)
	urdr.ProjectBatch(view, f.accounts, applyTo("v1"), movements()...)
	other := &trackedProcess{fixture: f, books: b, view: view, query: urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v1"))}
	for _, after := range []string{"", token} {
		if got, err := other.list(awaitCtx(t), "1", after); urdr.AppliedStatusOf(err) != urdr.AppliedLost {
			t.Errorf("without a record of the generation the query answered %v, %v", got, err)
		}
	}
}

type namedOnly struct{ *books }

func (n *namedOnly) Evidence(ctx context.Context, tx pgx.Tx, own urdr.ViewGeneration, positions []string) (urdr.ViewEvidence, error) {
	e, err := n.books.Evidence(ctx, tx, own, positions)
	e.Public = "v1"
	return e, err
}

// The evidence of anything else in the same database proves nothing.
func TestEvidenceBelongsToOneGenerationOfOneCell(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	urdrtest.Run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)

	second := process(b, p.cell, "v2", nil).migrated(t)
	second.wantStatus(t, token, urdr.AppliedWaiting)
	namesake := newFixtureFor(nil, func() urdr.Cell { return p.cell })
	other := urdr.NewTrackedView(namesake.app, "statements", "v1", b)
	urdr.ProjectBatch(other, namesake.accounts, applyTo("v2"), movements()...)
	if err := namesake.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, err := other.Applied(t.Context(), token); err != nil || got != urdr.AppliedWaiting {
		t.Errorf("another View: %v, %v", got, err)
	}

	// Another Cell gives the same accounts and versions other events.
	_, openAnother := testStore(t)
	foreign := process(b, openAnother(), "v1", nil)
	err := foreign.app.Migrate(t.Context())
	wantCode(t, err, connect.CodeFailedPrecondition)
	if !strings.Contains(err.Error(), "another Cell") {
		t.Error("the refusal does not say why:", err)
	}
}

// A Cell that replaces another one builds its lists under new View names.
func TestAnotherCellTakesNoViewAway(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	urdrtest.Run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)

	_, openAnother := testStore(t)
	next := process(b, openAnother(), "v2", nil)
	renamed := urdr.NewTrackedView(next.app, "ledger-2", "v1", b)
	// Its rows would need a table of their own. Nothing here writes twice.
	urdr.ProjectBatch(renamed, next.accounts, func(context.Context, pgx.Tx, []accountEnvelope) error { return nil }, movements()...)
	next.migrated(t)
	urdrtest.Run(t, next.app)
	other := next.put(t, "1", 5)
	if err := next.view.Await(awaitCtx(t), other); err != nil {
		t.Fatal(err)
	}
	next.wantStatus(t, other, urdr.AppliedAll)
	next.wantNotPublic(t, other)
	p.wantList(t, "1", token, 7)
	next.query = urdr.AppliedQuery(renamed, (*testv1.ListLedgerRequest).GetAfter, readFrom("v2"))
	next.wantList(t, "1", other, 5)
}

func TestAGenerationKeepsItsContract(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	urdrtest.Run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)
	build := func(set func(*fixture, *urdr.TrackedView[pgx.Tx]), opts ...urdr.GroupOption) *trackedProcess {
		f := newFixtureFor(nil, func() urdr.Cell { return p.cell })
		view := urdr.NewTrackedView(f.app, "ledger", "v1", b, opts...)
		set(f, view)
		return &trackedProcess{fixture: f, books: b, view: view, query: urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v1"))}
	}
	same := func(f *fixture, view *urdr.TrackedView[pgx.Tx]) {
		urdr.ProjectBatch(view, f.accounts, applyTo("v1"), movements()...)
	}
	for name, changed := range map[string]*trackedProcess{
		"every case": build(func(f *fixture, view *urdr.TrackedView[pgx.Tx]) {
			urdr.ProjectBatch(view, f.accounts, applyTo("v1"))
		}),
		"an upcaster": build(func(f *fixture, view *urdr.TrackedView[pgx.Tx]) {
			same(f, view)
			f.accounts.Upcast("cents", depositsInCents)
		}),
		"a revision":  build(same, urdr.WithHandlerVersion(2)),
		"shard order": build(same, urdr.WithMaxParked(0)),
	} {
		// A process that only answers queries never registers with the Cell.
		if status, err := changed.view.Applied(t.Context(), token); status != urdr.AppliedUnknown || connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: Applied = %v, %v", name, status, err)
		}
		if _, err := changed.list(awaitCtx(t), "1", token); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: the query answered %v", name, err)
		}
		if err := changed.app.Migrate(t.Context()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: started: %v", name, err)
		}
	}
	build(same, urdr.WithWorkers(3), urdr.WithMaxParked(5)).migrated(t).wantList(t, "1", token, 7)
}

// Each generation is another owner, so an obligation could not move on.
func TestATrackedViewCannotOwnRequiredProcessing(t *testing.T) {
	t.Parallel()
	defer func() {
		if got := fmt.Sprint(recover()); !strings.Contains(got, "a tracked View cannot own required processing") {
			t.Errorf("NewTrackedView = %s, want a panic", got)
		}
	}()
	urdr.NewTrackedView(newFixture(t).app, "ledger", "v1", newBooks(t), urdr.WithRequiredProcessing())
}

// The version of the conversion belongs to a generation. The code of the
// conversion does not, because no process can compare it.
func TestAGenerationKeepsItsConversion(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		b := newBooks(t)
		release := func(generation, version string, convert func(*testv1.AccountEvent) *testv1.AccountEvent) *trackedProcess {
			p := process(b, cell, generation, nil)
			p.accounts.Upcast(version, convert, urdr.WithSameCases)
			return p
		}
		first := release("v1", "cents", centsInPlace).migrated(t)
		stop := run(t, first.app)
		token := first.put(t, "1", 7)
		first.wantList(t, "1", token, 700)

		same := release("v1", "cents", func(e *testv1.AccountEvent) *testv1.AccountEvent { return centsInPlace(e) }).migrated(t)
		same.wantStatus(t, token, urdr.AppliedAll)
		same.wantList(t, "1", token, 700)
		stop()

		thousandths := func(e *testv1.AccountEvent) *testv1.AccountEvent {
			if d := e.GetDeposited(); d != nil {
				d.SetAmount(d.GetAmount() * 1000)
			}
			return e
		}
		mixed := release("v1", "thousandths", thousandths)
		if status, err := mixed.view.Applied(t.Context(), token); status != urdr.AppliedUnknown || connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("Applied = %v, %v from a generation with another conversion", status, err)
		}
		if got, err := mixed.list(awaitCtx(t), "1", token); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("a generation with another conversion answered %v, %v", got, err)
		}
		// Only the emission contract follows the new conversion.
		next := release("v2", "thousandths", thousandths)
		changeEmission(t, next.app, "thousandths")
		if err := mixed.app.Migrate(t.Context()); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "use a new generation") {
			t.Errorf("a process with another conversion joined the generation: %v", err)
		}
		next.migrated(t)
		run(t, next.app)
		if err := next.view.Await(awaitCtx(t), token); err != nil {
			t.Fatal(err)
		}
		next.wantStatus(t, token, urdr.AppliedAll)
		next.wantNotPublic(t, token)
		b.publish(t, "v2")
		next.wantList(t, "1", token, 7000)
	})
}

func (b *books) publish(t *testing.T, generation string) {
	t.Helper()
	b.exec(t, `UPDATE urdr_views SET public_id = (SELECT id FROM urdr_view_generations WHERE generation = $1)`, generation)
}

func TestAppliedQueryFollowsThePublicGeneration(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		ctx := awaitCtx(t)
		b := newBooks(t)
		old := process(b, cell, "v1", nil).migrated(t)
		next := process(b, cell, "v2", nil).migrated(t)
		either := func() ledgerQuery {
			f := newFixtureFor(nil, func() urdr.Cell { return cell })
			view := func(generation string) *urdr.TrackedView[pgx.Tx] {
				v := urdr.NewTrackedView(f.app, "ledger", generation, b)
				urdr.ProjectBatch(v, f.accounts, applyTo(generation), movements()...)
				return v
			}
			return urdr.AppliedQuery(view("v2"), (*testv1.ListLedgerRequest).GetAfter, readFrom("v2"),
				urdr.WithGeneration(view("v1"), readFrom("v1")))
		}()
		both := &trackedProcess{query: either}

		urdrtest.Run(t, old.app)
		token := old.put(t, "1", 7)
		old.wantList(t, "1", token, 7)
		both.wantList(t, "1", token, 7)
		// v2 has not caught up, and nobody reads it yet.
		_, err := next.list(ctx, "1", token)
		if urdr.AppliedStatusOf(err) != urdr.AppliedNotPublic {
			t.Error("a private generation answered:", err)
		}
		next.wantStatus(t, token, urdr.AppliedWaiting)

		// The public generation changes while a query waits for the old one.
		if err := ops.Pause(ctx, old.view); err != nil {
			t.Fatal(err)
		}
		second := old.put(t, "1", 5)
		answered := make(chan struct{})
		go func() {
			defer close(answered)
			both.wantList(t, "1", second, 12)
		}()
		if err := ops.Pause(ctx, next.view); err != nil {
			t.Fatal(err)
		}
		urdrtest.Run(t, next.app)
		b.publish(t, "v2")
		if err := ops.Resume(ctx, next.view); err != nil {
			t.Fatal(err)
		}
		<-answered
		_, err = old.list(ctx, "1", token)
		if urdr.AppliedStatusOf(err) != urdr.AppliedNotPublic {
			t.Error("a retired generation answered:", err)
		}
		// Its evidence stays true.
		old.wantStatus(t, token, urdr.AppliedAll)
		if b.total(t, "v1", "1") != 7 || b.total(t, "v2", "1") != 12 {
			t.Error("the generations share rows")
		}
	})
}

// haltedLane fails Passed for the subscribers it names.
type haltedLane struct {
	urdr.Cell
	halted sync.Map
}

func (c *haltedLane) Passed(ctx context.Context, r *urdrv1.PassedRequest) (*urdrv1.PassedResponse, error) {
	if code, ok := c.halted.Load(r.GetSubscriber()); ok {
		return nil, connect.NewError(code.(connect.Code), "the lane is halted")
	}
	return c.Cell.Passed(ctx, r)
}

// The query asks the Cell about the public generation alone.
func TestACandidatesTroubleStaysItsOwn(t *testing.T) {
	t.Parallel()
	for _, code := range []connect.Code{connect.CodeDataLoss, connect.CodeUnavailable} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			overBoth(t, func(t *testing.T, cell urdr.Cell) {
				ctx := awaitCtx(t)
				b := newBooks(t)
				old := process(b, cell, "v1", nil).migrated(t)
				next := process(b, cell, "v2", nil).migrated(t)
				urdrtest.Run(t, old.app)
				urdrtest.Run(t, next.app)
				token := old.put(t, "1", 7)
				old.wantList(t, "1", token, 7)
				if err := next.view.Await(ctx, token); err != nil {
					t.Fatal(err)
				}

				lanes := &haltedLane{Cell: cell}
				f := newFixtureFor(nil, func() urdr.Cell { return lanes })
				view := func(generation string) *urdr.TrackedView[pgx.Tx] {
					v := urdr.NewTrackedView(f.app, "ledger", generation, b)
					urdr.ProjectBatch(v, f.accounts, applyTo(generation), movements()...)
					return v
				}
				both := &trackedProcess{query: urdr.AppliedQuery(view("v2"), (*testv1.ListLedgerRequest).GetAfter, readFrom("v2"),
					urdr.WithGeneration(view("v1"), readFrom("v1")))}
				lanes.halted.Store("ledger@v2", code)
				both.wantList(t, "1", token, 7)
				both.wantList(t, "1", "", 7)

				// Its own trouble does count, until another one is public.
				lanes.halted.Delete("ledger@v2")
				lanes.halted.Store("ledger@v1", code)
				short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				want := code
				if code == connect.CodeUnavailable {
					want = connect.CodeDeadlineExceeded
				}
				_, err := both.list(short, "1", token)
				wantCode(t, err, want)
				answered := make(chan struct{})
				if code == connect.CodeUnavailable {
					go func() {
						defer close(answered)
						both.wantList(t, "1", token, 7)
					}()
				} else {
					close(answered)
				}
				b.publish(t, "v2")
				<-answered
				both.wantList(t, "1", token, 7)
			})
		})
	}
}

func storeNewerCase(t *testing.T, cell urdr.Cell, id string, permit *urdrv1.EmissionPermit) string {
	t.Helper()
	req := emailChanged(id, permit)
	if permit == nil {
		// A historical writer used a known name for an unknown field.
		// Only a Cell without an emission contract accepts it.
		req.GetEvents()[0].SetEventCase("deposited")
	}
	out, err := cell.CommitDecision(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return out.GetToken()
}

func TestANewerCaseIsNoTargetOfOtherCases(t *testing.T) {
	t.Parallel()
	overBoth(t, func(t *testing.T, cell urdr.Cell) {
		b := newBooks(t)
		p := process(b, cell, "v1", nil).migrated(t)
		permit := extendAccountEvents(t, cell, true)
		token := storeNewerCase(t, cell, "1", permit)
		// More than the streams that a shard may leave behind.
		for i := range 40 {
			storeNewerCase(t, cell, fmt.Sprint("newer", i), permit)
		}
		urdrtest.Run(t, p.app)
		p.wantList(t, "1", p.put(t, "1", 5), 5)
		p.wantRefused(t, token, urdr.AppliedNoTargets, connect.CodeFailedPrecondition)
		urdrtest.Settle(t, p.app)
		if err := p.view.Err(); err != nil {
			t.Error(err)
		}
	})
}

// Whoever may need the event waits for a release that knows its case.
func TestANewerCaseWaitsForItsReaders(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		stored  string
		options []urdr.ProjectOption[*testv1.AccountEvent]
		upcast  bool
		// fails is set when the event contradicts what this release knows. No later
		// release explains that.
		fails bool
	}{
		"every case":                     {"email_changed", nil, false, false},
		"an upcaster could convert it":   {"email_changed", movements(), true, false},
		"the stored name is a known one": {"deposited", movements(), false, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, open := testStore(t)
			b := newBooks(t)
			cell := open()
			if err := cell.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			var token string
			if c.stored == "deposited" {
				token = storeNewerCase(t, cell, "1", nil)
			}
			f := newFixtureFor(nil, func() urdr.Cell { return cell })
			view := urdr.NewTrackedView(f.app, "ledger", "v1", b, urdr.WithMaxBackoff(50*time.Millisecond))
			if c.upcast {
				f.accounts.Upcast("cents", depositsInCents)
			}
			urdr.ProjectBatch(view, f.accounts, applyTo("v1"), c.options...)
			p := &trackedProcess{fixture: f, books: b, view: view, query: urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v1"))}
			p.migrated(t)
			if token == "" {
				token = storeNewerCase(t, cell, "1", extendAccountEvents(t, cell, false))
			}
			urdrtest.Run(t, f.app)
			if c.fails {
				wantFailure(t, view)
			} else {
				wantWaitForRelease(t, f.app, view, "email_changed")
			}
			_, err := view.Applied(t.Context(), token)
			wantCode(t, err, connect.CodeFailedPrecondition)
		})
	}
}

// The release that introduces a case names the cases of the old generation. It
// is then the same one as without names, and goes on beside the new one.
func TestNamingEveryCaseKeepsTheGeneration(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	cell := open()
	register := func(opts ...urdr.ProjectOption[*testv1.AccountEvent]) *trackedProcess {
		f := newFixtureFor(nil, func() urdr.Cell { return cell })
		view := urdr.NewTrackedView(f.app, "ledger", "v1", b)
		urdr.ProjectBatch(view, f.accounts, applyTo("v1"), opts...)
		return (&trackedProcess{fixture: f, books: b, view: view}).migrated(t)
	}
	register()
	register(append(movements(), urdr.WithCase((*testv1.AccountEvent).GetOpened), urdr.WithCase((*testv1.AccountEvent).GetMoneyIn))...)
}

// A conversion that changes its input shows every time it runs too often.
func TestATrackedViewConvertsOnce(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	cell := open()
	if err := cell.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	stored := newFixtureFor(nil, func() urdr.Cell { return cell })
	out, err := stored.deposit.Execute(t.Context(), depositReq("1", 5))
	if err != nil {
		t.Fatal(err)
	}
	f := newFixtureFor(nil, func() urdr.Cell { return cell })
	f.accounts.Upcast("cents", func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if e.HasMoneyIn() {
			e.GetMoneyIn().SetCents(e.GetMoneyIn().GetCents() * 100)
		}
		return depositsInCents(e)
	})
	view := urdr.NewTrackedView(f.app, "ledger", "v1", b)
	// The stored case is another one than the case that the View applies.
	urdr.ProjectBatch(view, f.accounts, applyTo("v1"), urdr.WithCase((*testv1.AccountEvent).GetMoneyIn))
	// Decides in the new shape. The View gets the stored bytes, converted once.
	cents := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{MoneyIn: testv1.MoneyIn_builder{Cents: 2}.Build()}.Build()), nil
	})
	p := &trackedProcess{fixture: f, books: b, view: view, query: urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v1"))}
	changeEmission(t, f.app, "cents")
	p.migrated(t)
	urdrtest.Run(t, f.app)
	p.wantList(t, "1", out.Token, 500)
	p.wantStatus(t, out.Token, urdr.AppliedAll)
	again, err := cents.Execute(t.Context(), testv1.NoopRequest_builder{AccountId: "1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	p.wantList(t, "1", again.Token, 700)
}

func TestAPausedOrStoppedViewWaits(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	stop := run(t, p.app)
	p.wantList(t, "1", p.put(t, "1", 7), 7)
	if err := ops.Pause(t.Context(), p.view); err != nil {
		t.Fatal(err)
	}
	token := p.put(t, "1", 5)
	// More queries wait than the pool has connections. Reads still get one.
	waits := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var waiting sync.WaitGroup
		for range 2 * b.pool.Config().MaxConns {
			waiting.Go(func() {
				if _, err := p.list(ctx, "1", token); connect.CodeOf(err) != connect.CodeDeadlineExceeded {
					t.Error("a query did not wait:", err)
				}
			})
		}
		for ctx.Err() == nil {
			p.wantStatus(t, token, urdr.AppliedWaiting)
			p.wantList(t, "1", "", 7)
			time.Sleep(20 * time.Millisecond)
		}
		waiting.Wait()
	}
	waits()
	stop()
	if err := ops.Resume(t.Context(), p.view); err != nil {
		t.Fatal(err)
	}
	waits()
	next := process(b, open(), "v1", nil)
	urdrtest.Run(t, next.app)
	p.wantList(t, "1", token, 12)
}

func TestConcurrentWorkersApplyOnce(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	cell := open()
	lossy := &lostAcks{Cell: cell}
	lossy.left.Store(4)
	// Every process loses some of its grants after its updates committed.
	for i, c := range []urdr.Cell{lossy, cell, cell} {
		p := process(b, c, "v1", nil, urdr.WithWorkers(4))
		if i == 0 {
			p.migrated(t)
		}
		urdrtest.Run(t, p.app)
	}
	p := process(b, cell, "v1", nil)
	var tokens []string
	for i := range 60 {
		tokens = append(tokens, p.put(t, fmt.Sprint(i%3), 1))
	}
	ctx := awaitCtx(t)
	for _, token := range tokens {
		if _, err := p.list(ctx, "0", token); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		if got := b.total(t, "v1", fmt.Sprint(i)); got != 20 {
			t.Errorf("total of %d = %d, want 20", i, got)
		}
	}
}

func TestTrackedViewRegistration(t *testing.T) {
	t.Parallel()
	b := &books{pgreceipts.NewViews(new(pgxpool.Pool)), nil}
	app := urdr.New(urdrtest.NewCluster())
	accounts := testv1.NewAccountStream[Account](app)
	view := urdr.NewTrackedView(app, "ledger", "v1", b)
	urdr.ProjectBatch(view, accounts, applyTo("v1"))
	read := readFrom("v1")
	after := (*testv1.ListLedgerRequest).GetAfter
	other := urdr.NewTrackedView(app, "other", "v1", b)
	for name, misuse := range map[string]func(){
		"the same generation":  func() { urdr.NewTrackedView(app, "ledger", "v1", b) },
		"no generation":        func() { urdr.NewTrackedView(app, "ledger", "", b) },
		"a reserved character": func() { urdr.NewTrackedView(app, "ledger", "v@2", b) },
		"a View of its name":   func() { urdr.NewView(app, "ledger@v1") },
		"the same stream":      func() { urdr.ProjectBatch(view, accounts, applyTo("v1")) },
		"no handler":           func() { urdr.ProjectBatch(other, accounts, nil) },
		"a case twice": func() {
			urdr.ProjectBatch(other, accounts, applyTo("v1"), urdr.WithCase((*testv1.AccountEvent).GetOpened), urdr.WithCase((*testv1.AccountEvent).GetOpened))
		},
		"no case": func() {
			urdr.ProjectBatch(other, accounts, applyTo("v1"), urdr.WithCase(func(*testv1.AccountEvent) *testv1.Opened { return nil }))
		},
		"a copy":                  func() { urdr.NewTrackedView(app, "copy", "v1", b, urdr.WithStart(urdr.FromRelay("others"))) },
		"a copy of it":            func() { urdr.NewAction(app, "copy", urdr.WithStart(urdr.FromRelay("ledger@v1"))) },
		"another View's query":    func() { urdr.AppliedQuery(view, after, read, urdr.WithGeneration(other, read)) },
		"a generation twice":      func() { urdr.AppliedQuery(view, after, read, urdr.WithGeneration(view, read)) },
		"a query without a token": func() { urdr.AppliedQuery(view, nil, read) },
		"a query without a reader": func() {
			urdr.AppliedQuery[pgx.Tx, *testv1.ListLedgerRequest, *testv1.ListLedgerResponse](view, after, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("registration succeeded")
				}
			}()
			misuse()
		})
	}
	// Without a case the View might miss an event that it needs.
	if out := urdrtest.React(t, view, accounts, accountEnvelope{ID: "1", Event: &testv1.AccountEvent{}}); out.Err == nil {
		t.Error("an event without a known case was passed over")
	}
}

// The metric counts the events that the View applied, not those it was given.
func TestATrackedViewCountsWhatItApplied(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	cell := &lostAcks{Cell: open()}
	cell.left.Store(1)
	metrics := sdkmetric.NewManualReader()
	f := newFixtureFor(nil, func() urdr.Cell { return cell }, urdr.WithExtensions(func(x *urdr.Extender) {
		x.MeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics)))
	}))
	view := urdr.NewTrackedView(f.app, "ledger", "v1", b)
	urdr.ProjectBatch(view, f.accounts, applyTo("v1"), movements()...)
	if err := f.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Three of the five events are targets. The first acknowledgement gets lost.
	many := urdr.NewCommand(f.accounts, (*testv1.EmptyEventRequest).GetAccountId, func(Account, context.Context, *testv1.EmptyEventRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(depositedEvent(1), openedEvent("a"), depositedEvent(20), openedEvent("b"), depositedEvent(300)), nil
	})
	if _, err := many.Execute(t.Context(), testv1.EmptyEventRequest_builder{AccountId: "1"}.Build()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, f.app)
	urdrtest.Settle(t, f.app)
	if cell.left.Load() >= 0 {
		t.Fatal("the events came only once")
	}
	var rm metricdata.ResourceMetrics
	if err := metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	var applied int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "urdr.events.applied" {
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					applied += dp.Value
				}
			}
		}
	}
	if applied != 3 {
		t.Errorf("counted %d events, want 3", applied)
	}
}
