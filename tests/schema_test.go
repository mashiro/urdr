package urdr_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

const depositsTable = `CREATE TABLE IF NOT EXISTS deposits (account_id text PRIMARY KEY, total bigint NOT NULL)`

func projectDeposits(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	if e.Event.WhichEvent() != testv1.AccountEvent_Deposited_case {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO deposits (account_id, total) VALUES ($1, $2)
		ON CONFLICT (account_id) DO UPDATE SET total = deposits.total + $2`, e.ID, e.Event.GetDeposited().GetAmount())
	return err
}

func TestMigrateCreatesTheProjectionsTables(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "deposits", urdr.WithSchema(depositsTable)), f.accounts, projectDeposits)
	f.migrate(t)
	// Migrate runs the schema again, as each start of the application does.
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	var total int64
	if err := f.app.DB().QueryRowContext(ctx, `SELECT total FROM deposits WHERE account_id = '1'`).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 5 {
		t.Errorf("total = %d, want 5", total)
	}
}

func TestMigrateCreatesNothingWhenASchemaFails(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.NewBackground(f.app, "broken", urdr.WithSchema(`CREATE TABLE broken (`))
	err := f.app.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "projection broken") {
		t.Fatalf("Migrate: %v, want the broken projection's error", err)
	}
	if _, err := f.db.ExecContext(ctx, `SELECT count(*) FROM urdr_events`); err == nil {
		t.Error("urdr's tables were created")
	}
}

func TestMigratePreservesRecordedCommandOutcomes(t *testing.T) {
	t.Parallel()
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
