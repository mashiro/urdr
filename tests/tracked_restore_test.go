package urdr_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/cluster"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// A restore leaves the application's database as it was. Nothing tells whether
// the rows of a View belong to the events that the Cell still has.

// overRestores runs a test with a Cell and a function that restores its storage
// and opens it again: in the process, behind a server for each epoch, and behind
// one server that opens the storage again while its clients go on.
func overRestores(t *testing.T, test func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell)) {
	overRestoresWithin(t, 0, test)
}

func overRestoresWithin(t *testing.T, lifetime time.Duration, test func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell)) {
	for _, over := range []string{"direct", "http", "reopened"} {
		t.Run(over, func(t *testing.T) {
			t.Parallel()
			_, cell, restart := openTestCell(t, 4, 0, lifetime)
			if err := cell.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			if over == "direct" {
				test(t, cell, func() urdr.Cell { return restart(nil) })
				return
			}
			var handler *atomic.Pointer[http.Handler]
			var srv *httptest.Server
			connected := func(c urdr.Cell) urdr.Cell {
				h := http.Handler(cluster.Handler(c))
				if handler == nil || over == "http" {
					current := new(atomic.Pointer[http.Handler])
					handler = current
					srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { (*current.Load()).ServeHTTP(w, r) }))
					t.Cleanup(srv.Close)
				}
				handler.Store(&h)
				remote, err := urdr.Connect(context.Background(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				return remote
			}
			test(t, connected(cell), func() urdr.Cell { return connected(restart(nil)) })
		})
	}
}

// interrupted calls before in front of each step on the application's database.
type interrupted struct {
	*books
	before func(step string)
}

func (i *interrupted) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	i.before("transact")
	return i.books.Transact(ctx, fn)
}

func (i *interrupted) Claim(ctx context.Context, tx pgx.Tx, g urdr.ViewGeneration, positions []string) ([]string, error) {
	i.before("claim")
	return i.books.Claim(ctx, tx, g, positions)
}

func (i *interrupted) Snapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	i.before("snapshot")
	return i.books.Snapshot(ctx, fn)
}

func (i *interrupted) Save(ctx context.Context, tx pgx.Tx, view string, a urdr.ViewAuthority) error {
	i.before("save")
	return i.books.Save(ctx, tx, view, a)
}

// nth calls fn before the nth time that a step comes, counted from now.
func nth(step string, n int32, fn func()) func(string) {
	var count atomic.Int32
	return func(s string) {
		if s == step && count.Add(1) == n {
			fn()
		}
	}
}

func (b *books) evidence(t *testing.T) (positions []string) {
	t.Helper()
	rows, err := b.pool.Query(t.Context(), `SELECT position FROM urdr_view_results ORDER BY position`)
	if err != nil {
		t.Fatal(err)
	}
	if positions, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		t.Fatal(err)
	}
	return positions
}

func (b *books) publicViews(t *testing.T) (n int) {
	t.Helper()
	if err := b.pool.QueryRow(t.Context(), `SELECT count(public_id) FROM urdr_views`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// wantBefore checks that an error names the restore as its reason, and none of
// the reasons that ask for something else.
func wantBefore(t *testing.T, what string, err error) {
	t.Helper()
	if !urdr.BeforeRestore(err) || urdr.TokenExpired(err) || urdr.AppliedStatusOf(err) != urdr.AppliedUnknown {
		t.Errorf("%s: %v; want the restore", what, err)
	}
}

// wantClosed checks that the process answers nothing from its View.
func (p *trackedProcess) wantClosed(t *testing.T, what string, tokens ...string) {
	t.Helper()
	for _, token := range append(tokens, "") {
		if token != "" {
			status, err := p.view.Applied(t.Context(), token)
			if status != urdr.AppliedUnknown {
				t.Errorf("%s: Applied = %v", what, status)
			}
			wantBefore(t, what+": Applied", err)
		}
		got, err := p.list(awaitCtx(t), "1", token)
		if got != nil {
			t.Errorf("%s: the query with token %q read %v", what, token, got)
		}
		wantBefore(t, what+": the query", err)
	}
}

// rebuilt is a View under a new name with tables of its own, as an operator
// releases it after a restore. It gets no event before its resume.
func rebuilt(b *books, cell urdr.Cell) *trackedProcess {
	return processOn(b, b, cell, "ledger-2", "v2", nil)
}

func TestARestoreClosesATrackedView(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		ctx := awaitCtx(t)
		b := newBooks(t)
		old := process(b, cell, "v1", nil).migrated(t)
		stop := run(t, old.app)
		first := old.put(t, "1", 7)
		old.wantList(t, "1", first, 7)
		stop()
		kept := b.evidence(t)

		restored := restore()
		old.wantClosed(t, "the old process", first)

		// A process that only answers queries registers nothing.
		next := process(b, restored, "v1", nil)
		second := next.put(t, "1", 5)
		next.wantClosed(t, "a new process", first, second)
		err := next.app.Migrate(ctx)
		wantCode(t, err, connect.CodeFailedPrecondition)
		wantBefore(t, "Migrate", err)
		if err := ops.Resume(ctx, next.view); err != nil {
			t.Fatal(err)
		}
		stop = run(t, next.app)
		wantFailure(t, next.view)
		wantBefore(t, "the View", next.view.Err())
		stop()
		next.wantClosed(t, "a new process that ran", first, second)

		again := rebuilt(b, restored).migrated(t)
		if err := ops.Resume(ctx, again.view); err != nil {
			t.Fatal(err)
		}
		run(t, again.app)
		again.wantList(t, "1", second, 12)
		again.wantStatus(t, second, urdr.AppliedAll)
		_, err = again.view.Applied(ctx, first)
		wantBefore(t, "a token from before", err)
		again.wantList(t, "1", "", 12)
		// Another process of the same epoch finds everything as it is.
		rebuilt(b, restored).migrated(t).wantList(t, "1", second, 12)

		old.wantClosed(t, "the old process after the rebuild", first)
		wantBefore(t, "the old process registers", old.app.Migrate(ctx))
		if got := b.total(t, "v1", "1"); got != 7 {
			t.Errorf("the closed table has %d, want 7", got)
		}
		// The rebuilt View has the event of before under its own ID, and the
		// evidence of the closed one stays.
		all := b.evidence(t)
		for _, position := range append(kept, endOf(t, first), endOf(t, second)) {
			if !slices.Contains(all, position) {
				t.Errorf("no evidence of %s", position)
			}
		}
		if len(all) != 3 || epochOf(t, endOf(t, first)) == epochOf(t, endOf(t, second)) {
			t.Errorf("the evidence is %q", all)
		}
	})
}

// The Cell answers first and the evidence is read after that. A restore between
// the two leaves evidence of events that the Cell may no longer have.
func TestARestoreBeforeTheEvidenceIsRead(t *testing.T) {
	t.Parallel()
	for _, fenced := range []bool{false, true} {
		for name, c := range map[string]struct {
			// at counts the snapshots of the call up to the one after the answer.
			at  int32
			ask func(t *testing.T, p *trackedProcess, token string) error
		}{
			"Applied": {1, func(t *testing.T, p *trackedProcess, token string) error {
				status, err := p.view.Applied(t.Context(), token)
				if status != urdr.AppliedUnknown {
					t.Errorf("Applied = %v", status)
				}
				return err
			}},
			"a query": {2, func(t *testing.T, p *trackedProcess, token string) error {
				got, err := p.list(awaitCtx(t), "1", token)
				if got != nil {
					t.Errorf("the query read %v", got)
				}
				return err
			}},
			"a query without a token": {1, func(t *testing.T, p *trackedProcess, _ string) error {
				got, err := p.list(awaitCtx(t), "1", "")
				if got != nil {
					t.Errorf("the query read %v", got)
				}
				return err
			}},
		} {
			if fenced {
				name += " after another View registered"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
					b := newBooks(t)
					db := &interrupted{b, func(string) {}}
					p := processOn(b, db, cell, "ledger", "v1", nil).migrated(t)
					stop := run(t, p.app)
					token := p.put(t, "1", 7)
					p.wantList(t, "1", token, 7)
					stop()
					db.before = nth("snapshot", c.at, func() {
						restored := restore()
						if fenced {
							rebuilt(b, restored).migrated(t)
						}
					})
					wantBefore(t, "the answer", c.ask(t, p, token))
				})
			})
		}
	}
}

// A query that waits learns why waiting has become useless.
func TestARestoreEndsAWaitingQuery(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		p := process(b, cell, "v1", nil).migrated(t)
		token := p.put(t, "1", 7) // Nothing runs, so the View never applies it.
		asked := make(chan struct{})
		db := &interrupted{b, nth("snapshot", 3, func() { close(asked) })}
		waiting := processOn(b, db, cell, "ledger", "v1", nil)
		answered := make(chan error, 1)
		go func() {
			_, err := waiting.list(awaitCtx(t), "1", token)
			answered <- err
		}()
		<-asked
		restore()
		wantBefore(t, "the waiting query", <-answered)
	})
}

// A worker can hold a grant from before the restore. Once the application's
// database is in the new epoch, its transaction must not commit.
func TestAnOldUpdateAfterTheDatabaseMovedOn(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		db := &interrupted{b, func(string) {}}
		old := processOn(b, db, cell, "ledger", "v1", nil).migrated(t)
		reached, release := make(chan struct{}), make(chan struct{})
		var released sync.Once
		goOn := func() { released.Do(func() { close(release) }) }
		defer goOn()
		// Stop before the update takes the lock that protects its generation.
		db.before = nth("claim", 1, func() { close(reached); <-release })
		old.put(t, "1", 7)
		stop := run(t, old.app)
		select {
		case <-reached:
		case <-awaitCtx(t).Done():
			t.Fatal("the old View never tried to claim its event")
		}
		rebuilt(b, restore()).migrated(t)
		goOn()
		wantFailure(t, old.view)
		wantBefore(t, "the old View", old.view.Err())
		stop()
		if got := b.total(t, "v1", "1"); got != 0 {
			t.Errorf("the old update committed: %d", got)
		}
		if got := b.evidence(t); len(got) != 0 {
			t.Errorf("evidence of the old update: %q", got)
		}
	})
}

// An update that already runs commits before the database moves on, or not at
// all. So nothing changes the old tables after that.
func TestTheDatabaseMovesOnAfterRunningUpdates(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		reached, release := make(chan struct{}), make(chan struct{})
		var released sync.Once
		goOn := func() { released.Do(func() { close(release) }) }
		defer goOn()
		var once atomic.Bool
		old := process(b, cell, "v1", func(ctx context.Context, tx pgx.Tx, batch []accountEnvelope) error {
			if once.CompareAndSwap(false, true) {
				close(reached)
				<-release
			}
			return applyTo("v1")(ctx, tx, batch)
		}).migrated(t)
		old.put(t, "1", 7)
		stop := run(t, old.app)
		<-reached
		next := rebuilt(b, restore())
		migrated := make(chan error, 1)
		go func() { migrated <- next.app.Migrate(awaitCtx(t)) }()
		eventually(t, "the new process waits for the update", func() bool {
			select {
			case err := <-migrated:
				t.Fatalf("the database moved on beside a running update: %v", err)
			default:
			}
			var waits bool
			if err := b.pool.QueryRow(t.Context(), `SELECT EXISTS(SELECT FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waits); err != nil {
				t.Fatal(err)
			}
			return waits
		})
		goOn()
		if err := <-migrated; err != nil {
			t.Fatal(err)
		}
		if got := b.total(t, "v1", "1"); got != 7 {
			t.Errorf("the table has %d after the database moved on, want 7", got)
		}
		stop()
	})
}

// The Cell accepted a generation, and the restore came before the database made
// it public.
func TestAnOldGenerationDoesNotBecomePublic(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		var next *trackedProcess
		db := &interrupted{b, func(string) {}}
		// The transaction that makes it public is the second one.
		db.before = nth("transact", 2, func() { next = rebuilt(b, restore()).migrated(t) })
		old := processOn(b, db, cell, "ledger", "v1", nil)
		wantBefore(t, "Migrate", old.app.Migrate(awaitCtx(t)))
		if n := b.publicViews(t); n != 1 {
			t.Errorf("%d Views have a public generation, want the new one alone", n)
		}
		next.wantList(t, "1", "")
	})
}

// A generation that was still being built can hold removed events too.
func TestARestoreClosesACandidate(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		public := process(b, cell, "v1", nil).migrated(t)
		candidate := process(b, cell, "v2", nil).migrated(t)
		stop := run(t, candidate.app)
		token := candidate.put(t, "1", 7)
		if err := candidate.view.Await(awaitCtx(t), token); err != nil {
			t.Fatal(err)
		}
		candidate.wantStatus(t, token, urdr.AppliedAll)
		stop()
		restored := restore()
		public.wantClosed(t, "the public one", token)
		// This process reads no public generation, which is not the reason.
		candidate.wantClosed(t, "the candidate", token)
		next := process(b, restored, "v2", nil)
		wantBefore(t, "the candidate registers", next.app.Migrate(awaitCtx(t)))
		// A generation that starts empty is one of the new epoch, but the public
		// one stays closed and in its place.
		b.exec(t, `TRUNCATE ledger_v2`)
		fresh := processOn(b, b, restored, "ledger", "v3", applyTo("v2")).migrated(t)
		if err := ops.Resume(t.Context(), fresh.view); err != nil {
			t.Fatal(err)
		}
		run(t, fresh.app)
		later := fresh.put(t, "1", 5)
		if err := fresh.view.Await(awaitCtx(t), later); err != nil {
			t.Fatal(err)
		}
		fresh.wantStatus(t, later, urdr.AppliedAll)
		fresh.query = urdr.AppliedQuery(fresh.view, (*testv1.ListLedgerRequest).GetAfter, readFrom("v2"),
			urdr.WithGeneration(process(b, restored, "v1", nil).view, readFrom("v1")))
		_, err := fresh.list(awaitCtx(t), "1", "")
		wantBefore(t, "the query of the public generation", err)
	})
}

// The end of the query period hides no evidence and removes none.
func TestTheQueryPeriodEndsBeforeTheAnswer(t *testing.T) {
	t.Parallel()
	const lifetime = 2 * time.Second
	overRestoresWithin(t, lifetime, func(t *testing.T, cell urdr.Cell, _ func() urdr.Cell) {
		ctx := awaitCtx(t)
		b := newBooks(t)
		db := &interrupted{b, func(string) {}}
		p := processOn(b, db, cell, "ledger", "v1", nil).migrated(t)
		expired := func(token string) func() {
			return func() {
				eventually(t, "the token expires", func() bool { return urdr.TokenExpired(p.view.Await(ctx, token)) })
			}
		}
		wantExpired := func(what string, err error) {
			t.Helper()
			if !urdr.TokenExpired(err) || urdr.BeforeRestore(err) || urdr.AppliedStatusOf(err) != urdr.AppliedUnknown || connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Errorf("%s: %v; want that the token expired", what, err)
			}
		}
		// Nothing runs yet, so this query waits until the end.
		_, err := p.list(ctx, "1", p.put(t, "1", 7))
		wantExpired("the waiting query", err)

		urdrtest.Run(t, p.app)
		first := p.put(t, "1", 5)
		p.wantList(t, "1", first, 12)
		db.before = nth("snapshot", 1, expired(first))
		status, err := p.view.Applied(ctx, first)
		if status != urdr.AppliedUnknown {
			t.Errorf("Applied = %v after the end of the period", status)
		}
		wantExpired("Applied", err)

		second := p.put(t, "1", 1)
		p.wantList(t, "1", second, 13)
		db.before = nth("snapshot", 2, expired(second))
		got, err := p.list(ctx, "1", second)
		if got != nil {
			t.Errorf("the query read %v after the end of the period", got)
		}
		wantExpired("the query", err)

		db.before = func(string) {}
		p.wantList(t, "1", "", 13)
		if n := len(b.evidence(t)); n != 3 {
			t.Errorf("%d results are left of 3", n)
		}
	})
}

// awayCell does not answer while it is away, as a Cell that is down.
type awayCell struct {
	urdr.Cell
	away atomic.Bool
}

func (c *awayCell) err() error {
	if c.away.Load() {
		return connect.NewError(connect.CodeUnavailable, "the Cell is away")
	}
	return nil
}

func (c *awayCell) Passed(ctx context.Context, r *urdrv1.PassedRequest) (*urdrv1.PassedResponse, error) {
	if err := c.err(); err != nil {
		return nil, err
	}
	return c.Cell.Passed(ctx, r)
}

func (c *awayCell) ScanState(ctx context.Context, r *urdrv1.ScanStateRequest) (*urdrv1.ScanStateResponse, error) {
	if err := c.err(); err != nil {
		return nil, err
	}
	return c.Cell.ScanState(ctx, r)
}

// While the Cell is away, nobody knows whether it comes back restored. That is
// another answer than the one after a restore.
func TestACellThatIsAwayIsNotARestoredOne(t *testing.T) {
	t.Parallel()
	overRestores(t, func(t *testing.T, cell urdr.Cell, restore func() urdr.Cell) {
		b := newBooks(t)
		away := &awayCell{Cell: cell}
		p := process(b, away, "v1", nil).migrated(t)
		stop := run(t, p.app)
		token := p.put(t, "1", 7)
		p.wantList(t, "1", token, 7)
		stop()

		away.away.Store(true)
		_, err := p.view.Applied(t.Context(), token)
		wantCode(t, err, connect.CodeUnavailable)
		got, err := p.list(awaitCtx(t), "1", "")
		if got != nil || connect.CodeOf(err) != connect.CodeUnavailable || urdr.BeforeRestore(err) {
			t.Errorf("the query without a token = %v, %v; want Unavailable", got, err)
		}
		short, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		if _, err := p.list(short, "1", token); connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Errorf("the query with a token: %v; want that it waited", err)
		}

		away.away.Store(false)
		p.wantStatus(t, token, urdr.AppliedAll)
		p.wantList(t, "1", token, 7)
		p.wantList(t, "1", "", 7)

		away.away.Store(true)
		restore()
		_, err = p.list(awaitCtx(t), "1", "")
		wantCode(t, err, connect.CodeUnavailable)
		away.away.Store(false)
		p.wantClosed(t, "after the restore", token)
	})
}
