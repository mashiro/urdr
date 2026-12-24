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

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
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
func process(b *books, cell urdr.Cell, generation string, apply applyFunc, opts ...urdr.ReactorOption) *trackedProcess {
	f := newFixtureFor(nil, func() urdr.Cell { return cell })
	if apply == nil {
		apply = applyTo(generation)
	}
	view := urdr.NewTrackedView(f.app, "ledger", generation, b, opts...)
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
		b.exec(t, `DELETE FROM urdr_view_results WHERE position = $1`, endOf(t, first))
		p.wantRefused(t, first, urdr.AppliedLost, connect.CodeDataLoss)
		p.wantStatus(t, more, urdr.AppliedAll)

		urdrtest.Settle(t, p.app)
		if err := p.accounts.Delete(ctx, "2"); err != nil {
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

func TestAnOmittedUpdateNeverCommits(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	token := p.put(t, "1", 7)
	b.exec(t, `INSERT INTO urdr_view_results SELECT view, id, $1, 'omitted' FROM urdr_view_generations`, endOf(t, token))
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
	other := urdr.NewReactor(p.app, "others")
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
	beside := urdr.NewReactor(next.app, "beside")
	urdr.Observe(beside, next.accounts, func(context.Context, accountDelivery) error { return nil })
	urdrtest.Run(t, next.app)
	if err := beside.Await(ctx, second); err != nil {
		t.Fatal(err)
	}
	end()
	next.wantList(t, "1", second, 12)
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

func TestALostApplicationDatabaseIsNoticed(t *testing.T) {
	t.Parallel()
	_, open := testStore(t)
	b := newBooks(t)
	p := process(b, open(), "v1", nil).migrated(t)
	stop := run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)
	b.exec(t, `TRUNCATE urdr_views, urdr_view_generations, urdr_view_results, ledger_v1`)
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
	next.wantRefused(t, token, urdr.AppliedLost, connect.CodeDataLoss)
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

func TestAGenerationKeepsItsContract(t *testing.T) {
	t.Parallel()
	b := newBooks(t)
	_, open := testStore(t)
	p := process(b, open(), "v1", nil).migrated(t)
	urdrtest.Run(t, p.app)
	token := p.put(t, "1", 7)
	p.wantList(t, "1", token, 7)
	build := func(set func(*fixture, *urdr.TrackedView[pgx.Tx]), opts ...urdr.ReactorOption) *trackedProcess {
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
			f.accounts.Upcast(depositsInCents)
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

func (b *books) publish(t *testing.T, generation string) {
	t.Helper()
	b.exec(t, `UPDATE urdr_views SET public_generation = $1`, generation)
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
		if err := old.view.Pause(ctx); err != nil {
			t.Fatal(err)
		}
		second := old.put(t, "1", 5)
		answered := make(chan struct{})
		go func() {
			defer close(answered)
			both.wantList(t, "1", second, 12)
		}()
		if err := next.view.Pause(ctx); err != nil {
			t.Fatal(err)
		}
		urdrtest.Run(t, next.app)
		b.publish(t, "v2")
		if err := next.view.Resume(ctx); err != nil {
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
	f.accounts.Upcast(func(e *testv1.AccountEvent) *testv1.AccountEvent {
		if e.HasMoneyIn() {
			e.GetMoneyIn().SetCents(e.GetMoneyIn().GetCents() * 100)
		}
		return depositsInCents(e)
	})
	view := urdr.NewTrackedView(f.app, "ledger", "v1", b)
	// The stored case is another one than the case that the View applies.
	urdr.ProjectBatch(view, f.accounts, applyTo("v1"), urdr.WithCase((*testv1.AccountEvent).GetMoneyIn))
	p := &trackedProcess{fixture: f, books: b, view: view, query: urdr.AppliedQuery(view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v1"))}
	p.migrated(t)
	urdrtest.Run(t, f.app)
	p.wantList(t, "1", out.Token, 500)
	p.wantStatus(t, out.Token, urdr.AppliedAll)
	// Decide in the new shape. The View gets the stored bytes, converted once.
	cents := urdr.NewCommand(stored.accounts, (*testv1.NoopRequest).GetAccountId, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{MoneyIn: testv1.MoneyIn_builder{Cents: 2}.Build()}.Build()), nil
	})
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
	if err := p.view.Pause(t.Context()); err != nil {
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
	if err := p.view.Resume(t.Context()); err != nil {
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
		"a copy":                  func() { urdr.NewTrackedView(app, "copy", "v1", b, urdr.WithStart(urdr.FromReactor("others"))) },
		"a copy of it":            func() { urdr.NewReactor(app, "copy", urdr.WithStart(urdr.FromReactor("ledger@v1"))) },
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
