package urdr_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

const depositsTable = `CREATE TABLE deposits (account_id text PRIMARY KEY, total bigint NOT NULL)`

func projectDeposits(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	if e.Event.WhichEvent() != testv1.AccountEvent_Deposited_case {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO deposits (account_id, total) VALUES ($1, $2)
		ON CONFLICT (account_id) DO UPDATE SET total = deposits.total + $2`, e.ID, e.Event.GetDeposited().GetAmount())
	return err
}

// depositsV1Table is the deposits' second version: it counts them too, and
// takes the first version's rows, so that only the version tells them
// apart.
const depositsV1Table = `
CREATE TABLE deposits (account_id text PRIMARY KEY, total bigint NOT NULL, count bigint NOT NULL DEFAULT 0);
CREATE INDEX deposits_count ON deposits (count)`

// projectDepositsV1 projects the deposits' second version, with totals in
// cents.
func projectDepositsV1(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	if e.Event.WhichEvent() != testv1.AccountEvent_Deposited_case {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO deposits (account_id, total, count) VALUES ($1, $2, 1)
		ON CONFLICT (account_id) DO UPDATE SET total = deposits.total + $2, count = deposits.count + 1`,
		e.ID, e.Event.GetDeposited().GetAmount()*100)
	return err
}

// depositsApp is another process on the fixture's database with the
// deposits projection made by newDeposits, in the version that
// projectDepositsV1 writes when v1 is set.
func depositsApp(t *testing.T, f *fixture, newDeposits func(*urdr.App, string, ...urdr.ProjectionOption) urdr.Projection, v1 bool) (*urdr.App, urdr.Projection) {
	t.Helper()
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	if v1 {
		p := newDeposits(app, "deposits", urdr.WithSchema(depositsV1Table, "deposits"), urdr.WithVersion(1))
		urdr.On(p, accounts, projectDepositsV1)
		return app, p
	}
	p := newDeposits(app, "deposits", urdr.WithSchema(depositsTable, "deposits"))
	urdr.On(p, accounts, projectDeposits)
	return app, p
}

func newInline(app *urdr.App, name string, opts ...urdr.ProjectionOption) urdr.Projection {
	return urdr.NewInline(app, name, opts...)
}

func newBackground(app *urdr.App, name string, opts ...urdr.ProjectionOption) urdr.Projection {
	return urdr.NewBackground(app, name, opts...)
}

// depositsOf reads an account's deposits: the total, and the count when the
// table has one (else -1).
func depositsOf(t *testing.T, db *sql.DB, id string) (total, count int64) {
	t.Helper()
	err := db.QueryRow(`SELECT total, count FROM deposits WHERE account_id = $1`, id).Scan(&total, &count)
	if err != nil {
		if err := db.QueryRow(`SELECT total FROM deposits WHERE account_id = $1`, id).Scan(&total); err != nil {
			t.Fatal(err)
		}
		return total, -1
	}
	return total, count
}

func TestMigrateCreatesTheProjectionsTablesOnce(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "deposits", urdr.WithSchema(depositsTable, "deposits")), f.accounts, projectDeposits)
	f.migrate(t)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	// Migrate again, as each start of the application does: the tables
	// and their rows stay.
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if total, _ := depositsOf(t, f.db, "1"); total != 5 {
		t.Errorf("total = %d, want 5", total)
	}
}

func TestMigrateFailsOnABrokenSchema(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.NewBackground(f.app, "broken", urdr.WithSchema(`CREATE TABLE broken (`, "broken"))
	err := f.app.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "projection broken") {
		t.Fatalf("Migrate: %v, want the broken projection's error", err)
	}
	// Nothing of it is recorded, so the next Migrate tries again.
	if err := f.app.Migrate(ctx); err == nil {
		t.Error("the second Migrate succeeded")
	}
}

func TestANewInlineProjectionAppliesTheEventsBeforeIt(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	for _, amount := range []int64{5, 7} {
		if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	app, _ := depositsApp(t, f, newInline, false)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if total, _ := depositsOf(t, f.db, "1"); total != 12 {
		t.Errorf("total = %d, want 12", total)
	}
}

func TestRaisingTheVersionRebuildsAProjection(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func(*urdr.App, string, ...urdr.ProjectionOption) urdr.Projection
	}{{"inline", newInline}, {"background", newBackground}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			f.migrate(t)
			old, _ := depositsApp(t, f, tc.new, false)
			if err := old.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for _, amount := range []int64{5, 7} {
				if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
					t.Fatal(err)
				}
			}
			app, _ := depositsApp(t, f, tc.new, true)
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			urdrtest.Run(t, app)
			urdrtest.Settle(t, app)
			if total, count := depositsOf(t, f.db, "1"); total != 1200 || count != 2 {
				t.Errorf("deposits = %d in %d, want 1200 in 2", total, count)
			}
			// The next start leaves the tables as they are.
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if total, count := depositsOf(t, f.db, "1"); total != 1200 || count != 2 {
				t.Errorf("after migrating again, deposits = %d in %d, want 1200 in 2", total, count)
			}
		})
	}
}

func TestProcessesMigratingAtOnceBuildANewProjectionOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func(*urdr.App, string, ...urdr.ProjectionOption) urdr.Projection
	}{{"inline", newInline}, {"background", newBackground}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			f.migrate(t)
			for _, amount := range []int64{5, 7} {
				if _, err := f.deposit.Execute(ctx, depositReq("1", amount)); err != nil {
					t.Fatal(err)
				}
			}
			const processes = 4
			apps := make([]*urdr.App, processes)
			for i := range apps {
				apps[i], _ = depositsApp(t, f, tc.new, true)
			}
			errs := make(chan error, processes)
			for _, app := range apps {
				go func() { errs <- app.Migrate(ctx) }()
			}
			for range processes {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
			urdrtest.Run(t, apps[0])
			urdrtest.Settle(t, apps[0])
			if total, count := depositsOf(t, f.db, "1"); total != 1200 || count != 2 {
				t.Errorf("deposits = %d in %d, want 1200 in 2", total, count)
			}
		})
	}
}

func TestRaisingTheVersionResetsTablesMadeElsewhere(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t, depositsTable)
	reset := urdr.WithReset(func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM deposits`)
		return err
	})
	old := urdr.New(f.another())
	urdr.On(urdr.NewInline(old, "deposits", reset), urdr.NewStream[Account, *testv1.AccountEvent](old, "account"), projectDeposits)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	// Doubling what the projection writes, without touching the table.
	app := urdr.New(f.another())
	urdr.On(urdr.NewInline(app, "deposits", reset, urdr.WithVersion(1)), urdr.NewStream[Account, *testv1.AccountEvent](app, "account"),
		func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
			if e.Event.WhichEvent() != testv1.AccountEvent_Deposited_case {
				return nil
			}
			_, err := tx.ExecContext(ctx, `
				INSERT INTO deposits (account_id, total) VALUES ($1, $2)
				ON CONFLICT (account_id) DO UPDATE SET total = deposits.total + $2`, e.ID, 2*e.Event.GetDeposited().GetAmount())
			return err
		})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if total, _ := depositsOf(t, f.db, "1"); total != 10 {
		t.Errorf("total = %d, want 10", total)
	}
}

func TestMigrateRefusesAChangedSchemaWithoutANewVersion(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	old, _ := depositsApp(t, f, newInline, false)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.On(urdr.NewInline(app, "deposits", urdr.WithSchema(depositsV1Table, "deposits")), accounts, projectDepositsV1)
	err := app.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "WithVersion") {
		t.Fatalf("Migrate: %v, want an error asking for a new version", err)
	}
}

func TestMigrateRefusesAnOlderVersion(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	app, _ := depositsApp(t, f, newBackground, true)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	old, _ := depositsApp(t, f, newBackground, false)
	err := old.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("Migrate: %v, want an error naming the newer version", err)
	}
}

func TestAnOlderProcessLeavesTheRebuiltProjectionAlone(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	old, oldDeposits := depositsApp(t, f, newBackground, false)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, old)
	// A deploy starts a process with the next version while the old one
	// still runs.
	app, _ := depositsApp(t, f, newBackground, true)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var last urdr.Result[Account]
	for _, amount := range []int64{5, 7} {
		r, err := f.deposit.Execute(ctx, depositReq("1", amount))
		if err != nil {
			t.Fatal(err)
		}
		last = r
	}
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := oldDeposits.(*urdr.Background).Await(short, last.Position); err == nil {
		t.Fatal("the old process applied the events")
	}
	err := oldDeposits.(*urdr.Background).Rebuild(ctx)
	wantCode(t, err, connect.CodeFailedPrecondition)
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	if total, count := depositsOf(t, f.db, "1"); total != 1200 || count != 2 {
		t.Errorf("deposits = %d in %d, want 1200 in 2", total, count)
	}
}

func TestRebuildCreatesTheSchemasTablesAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func(*urdr.App, string, ...urdr.ProjectionOption) urdr.Projection
	}{{"inline", newInline}, {"background", newBackground}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixture(t)
			f.migrate(t)
			app, p := depositsApp(t, f, tc.new, true)
			if err := app.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
				t.Fatal(err)
			}
			urdrtest.Run(t, app)
			urdrtest.Settle(t, app)
			if _, err := f.db.ExecContext(ctx, `UPDATE deposits SET total = 0`); err != nil {
				t.Fatal(err)
			}
			switch p := p.(type) {
			case *urdr.Inline:
				err := p.Rebuild(ctx)
				if err != nil {
					t.Fatal(err)
				}
			case *urdr.Background:
				if err := p.Rebuild(ctx); err != nil {
					t.Fatal(err)
				}
				urdrtest.Settle(t, app)
			}
			if total, count := depositsOf(t, f.db, "1"); total != 500 || count != 1 {
				t.Errorf("deposits = %d in %d, want 500 in 1", total, count)
			}
		})
	}
}

func TestProjectionOptionsMisusedPanic(t *testing.T) {
	t.Parallel()
	reset := urdr.WithReset(func(context.Context, *sql.Tx) error { return nil })
	for name, opts := range map[string][]urdr.ProjectionOption{
		"schema without tables":  {urdr.WithSchema(depositsTable)},
		"tables without schema":  {urdr.WithSchema("", "deposits")},
		"schema and reset":       {urdr.WithSchema(depositsTable, "deposits"), reset},
		"version without tables": {urdr.WithVersion(1)},
		"negative version":       {urdr.WithSchema(depositsTable, "deposits"), urdr.WithVersion(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("no panic")
				}
			}()
			urdr.NewBackground(urdr.New(nil), "deposits", opts...)
		})
	}
}

func TestMigratePreservesRecordedCommandOutcomes(t *testing.T) {
	t.Parallel()
	if onDefault() {
		t.Skip("the default adapter never had the schema this migrates from")
	}
	f := newFixture(t)
	f.migrate(t)
	ctx := t.Context()
	accepted := withID(openReq("1", "a@example.com"), "accepted")
	first, err := f.open.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	rejected := withID(openReq("1", "a@example.com"), "rejected")
	if _, err := f.open.Execute(ctx, rejected); err == nil {
		t.Fatal("want rejection")
	}
	// Recreate the previous schema, which stored only code and message.
	for _, query := range []string{
		`ALTER TABLE urdr_commands DROP COLUMN rejection`,
		`ALTER TABLE urdr_commands ADD COLUMN code INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE urdr_commands ADD COLUMN message TEXT NOT NULL DEFAULT ''`,
		`UPDATE urdr_commands SET code = 9, message = 'already open' WHERE key = 'app/rejected'`,
	} {
		if _, err := f.db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := f.app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	again, err := f.open.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != first.Version || again.Position != first.Position || again.State != first.State {
		t.Errorf("repeat = %+v, want %+v", again, first)
	}
	_, err = f.open.Execute(ctx, rejected)
	if err == nil || !strings.Contains(err.Error(), "already open") {
		t.Fatalf("error = %v", err)
	}
}
